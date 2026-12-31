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
import io.questdb.cairo.ImplicitCastException;
import io.questdb.cairo.SqlJitMode;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.std.CharSequenceHashSet;
import io.questdb.std.IntList;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.str.Utf8String;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.BindVarTuple;
import io.questdb.test.tools.BindVariableTestSetter;
import io.questdb.test.tools.CountingSqlExecutionCircuitBreaker;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * A WHERE conjunct on a table that runs before a RIGHT or FULL join filters after that join, where it
 * also drops the rows that the join NULL-extends. When a conjunct of the table is false on its NULL
 * row, SqlOptimiser also filters the scan of the table with a copy of every stable conjunct of the
 * table, see SqlOptimiser.addScanFilterBeforeNullingJoin(). The copies remove only rows that the
 * post-join filter drops anyway, so the rows stay the same while interval scans and JIT filters come
 * back. When a later join matches on a table that a RIGHT or FULL join before the last one NULL-extends,
 * a copy of the first conjunct that is false on the NULL row also filters after that RIGHT or FULL join,
 * see SqlOptimiser.addNullExtensionFilters().
 * <p>
 * Data D: t0 holds r1 (c 1, k 0, ts 2024-01-05T01:00), r2 (2, 1, 2024-01-05T02:00), r3 (NULL, 2,
 * 2024-01-05T03:00) and r4 (1, 3, 2024-01-06T01:00); t1 holds k 0, 1 and 5; t2 holds k 0, 1, 2 and 9.
 * Shape X, "t0 CROSS JOIN t1 RIGHT JOIN t2 ON t2.k = t1.k", matches every t0 row with t2 rows 0 and 1,
 * and NULL-extends t2 rows 2 and 9. Shape Y, "t0 CROSS JOIN t1 RIGHT JOIN t2 ON t2.k = t0.k", matches
 * r1, r2 and r3 three times each (once per t1 row), r4 never, and NULL-extends t2 row 9. t3 holds k 1,
 * 2, NULL and NULL, and joins on t0.c after a RIGHT or FULL join of t1.
 * The expected counts follow by hand from the data, and agree with DuckDB with = written as
 * IS NOT DISTINCT FROM and QuestDB's != as IS DISTINCT FROM.
 */
public class RightJoinWhereScanFilterTest extends AbstractCairoTest {
    private static final Pattern OUTER_JOIN = Pattern.compile("(Left|Right|Full) (?:Outer )?Join|Outer Cross Join");
    private static final String X_FULL_JOINS = "FROM t0 CROSS JOIN t1 FULL JOIN t2 ON t2.k = t1.k";
    private static final String X_JOINS = "FROM t0 CROSS JOIN t1 RIGHT JOIN t2 ON t2.k = t1.k";
    private static final String Y_JOINS = "FROM t0 CROSS JOIN t1 RIGHT JOIN t2 ON t2.k = t0.k";

    @Test
    public void testAsOfJoinMasterFilteredSlaveNot() throws Exception {
        // t0 is the master of the ASOF join, so a copy filters its scan without changing which t3
        // row each remaining t0 row matches. t3 is the slave, which the post-join rule of
        // LEFT/ASOF/LT slaves keeps unchanged. ASOF matches r1 and r2 with v 1, r3 and r4 with v 2;
        // t2 rows 0 and 1 match every t0 row through t1.
        assertMemoryLeak(() -> {
            createTables();
            execute("CREATE TABLE t3 (v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO t3 VALUES (1, '2024-01-05T00:30:00.000000Z'), (2, '2024-01-05T02:30:00.000000Z')");
            final String joins = "FROM t0 ASOF JOIN t3 CROSS JOIN t1 RIGHT JOIN t2 ON t2.k = t1.k";
            assertCount("SELECT count(*) " + joins + " WHERE t0.c = 1", 4);
            assertQuery("SELECT count(*) " + joins + " WHERE t0.c = 1")
                    .noLeakCheck()
                    .withBatchPlanContaining("filter: t0.c = 1")
                    .assertsPlanContaining("filter: c=1");
            assertCount("SELECT count(*) " + joins + " WHERE t3.v = 1", 4);
            assertQuery("SELECT count(*) " + joins + " WHERE t3.v = 1")
                    .noLeakCheck()
                    .withBatchPlanContaining("Filter", "filter: t3.v = 1")
                    .withBatchPlanMatching("(?s)\\|\\s+\\d+ \\|[^\\n]*Table Scan\\s*\\| t3\\s*\\|")
                    .assertsPlanNotContaining("filter: v=1");
        });
    }

    @Test
    public void testBindVariableComparisonOperandTypes() throws Exception {
        // c > $1 is false on a NULL c whatever the value, so its copy filters the scan for any bind
        // type. Over shape Y, r1 (c 1) and r2 (c 2) match three times each.
        assertMemoryLeak(() -> {
            createTables();
            final String sql = "SELECT count(*) " + Y_JOINS + " WHERE t0.c > $1";
            assertBindCounts(sql, true,
                    BindVarTuple.ok("INT MIN+1", "count\n6\n", s -> s.setInt(0, Integer.MIN_VALUE + 1)),
                    BindVarTuple.ok("INT NULL", "count\n0\n", s -> s.setInt(0, Numbers.INT_NULL))
            );
            assertBindCounts(sql, true,
                    BindVarTuple.ok("LONG max", "count\n0\n", s -> s.setLong(0, Long.MAX_VALUE)),
                    BindVarTuple.ok("LONG MIN+1", "count\n6\n", s -> s.setLong(0, Long.MIN_VALUE + 1))
            );
            assertBindCounts(sql, true,
                    BindVarTuple.ok("DOUBLE -1e300", "count\n6\n", s -> s.setDouble(0, -1e300)),
                    BindVarTuple.ok("DOUBLE NaN", "count\n0\n", s -> s.setDouble(0, Double.NaN))
            );
            // A STRING bind variable against an INT column can throw ImplicitCastException at runtime
            // for an unparseable value, so Conditional Filter guards the scan copy at open time.
            assertConditionalBindCounts(sql,
                    BindVarTuple.ok("STRING 0", "count\n6\n", s -> s.setStr(0, "0")),
                    BindVarTuple.ok("STRING NULL", "count\n0\n", s -> s.setStr(0, null))
            );
        });
    }

    @Test
    public void testBindVariables() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            // c = $1 is true on a NULL c when the value is NULL: r3 three times and the NULL row of
            // t2 row 9. Conditional Filter guards the scan copy at open time so non-null values filter
            // the scan while NULL falls back to the unfiltered scan.
            assertConditionalBindCounts("SELECT count(*) " + Y_JOINS + " WHERE t0.c = $1",
                    BindVarTuple.ok("1", "count\n3\n", s -> s.setInt(0, 1)),
                    BindVarTuple.ok("NULL", "count\n4\n", s -> s.setInt(0, Numbers.INT_NULL)),
                    BindVarTuple.ok("2", "count\n3\n", s -> s.setInt(0, 2)),
                    BindVarTuple.ok("NULL again", "count\n4\n", s -> s.setInt(0, Numbers.INT_NULL))
            );
            // ts > $1 is null-rejecting for a typed TIMESTAMP bind and a STRING bind alike: the comparison
            // parses a STRING bind once as the cursor opens, so an unparseable value fails the query there,
            // whichever input reads the conjunct, and the Interval forward scan needs no guard.
            assertBindCounts("SELECT count(*) " + Y_JOINS + " WHERE t0.ts > $1", true,
                    BindVarTuple.ok("01:30", "count\n6\n", s -> s.setTimestamp(0, 1_704_418_200_000_000L)),
                    BindVarTuple.ok("NULL", "count\n0\n", s -> s.setTimestamp(0, Numbers.LONG_NULL))
            );
            assertBindCounts("SELECT count(*) " + Y_JOINS + " WHERE t0.ts > $1", true,
                    BindVarTuple.ok("01:30", "count\n6\n", s -> s.setStr(0, "2024-01-05T01:30:00.000000Z")),
                    BindVarTuple.ok("NULL", "count\n0\n", s -> s.setStr(0, null))
            );
            // an unparseable STRING bind fails the query as its cursor opens, before any row reads the conjunct
            for (String predicate : new String[]{"t0.ts > $1", "t0.ts BETWEEN $1 AND $2"}) {
                bindVariableService.clear();
                bindVariableService.setStr(0, "not a timestamp");
                bindVariableService.setStr(1, "2024-01-06");
                try (RecordCursorFactory factory = select("SELECT count(*) " + Y_JOINS + " WHERE " + predicate)) {
                    try (RecordCursor ignore = factory.getCursor(sqlExecutionContext)) {
                        Assert.fail("Expected ImplicitCastException as the cursor opens: " + predicate);
                    } catch (ImplicitCastException e) {
                        TestUtils.assertContains(e.getFlyweightMessage(), "inconvertible value: `not a timestamp` [STRING -> TIMESTAMP]");
                    }
                }
            }
            // ts >= $1 AND ts < $2 with STRING binds: ts < $2 rejects the NULL of a NULL-extended row for
            // every value, so the bounds filter the scan unconditionally and run Interval forward scan.
            assertBindCounts("SELECT count(*) " + X_JOINS + " WHERE t0.ts >= $1 AND t0.ts < $2", true,
                    BindVarTuple.ok("day", "count\n6\n", s -> {
                        s.setStr(0, "2024-01-05");
                        s.setStr(1, "2024-01-06");
                    }),
                    BindVarTuple.ok("NULL", "count\n0\n", s -> {
                        s.setStr(0, null);
                        s.setStr(1, "2024-01-06");
                    })
            );
            // ts >= $1 alone accepts the NULL rows of t2 rows 2 and 9 for a NULL value, as NULL >= NULL
            // holds. Conditional Filter runs Interval forward scan for non-null $1 and full scan for NULL.
            assertConditionalBindCounts("SELECT count(*) " + X_JOINS + " WHERE t0.ts >= $1",
                    BindVarTuple.ok("day", "count\n8\n", s -> s.setStr(0, "2024-01-05")),
                    BindVarTuple.ok("NULL", "count\n2\n", s -> s.setStr(0, null)),
                    BindVarTuple.ok("day again", "count\n8\n", s -> s.setStr(0, "2024-01-05"))
            );
            // both bounds accept NULL for NULL values: only the NULL row of t2 row 9. Conditional Filter
            // runs Interval forward scan when $1 is non-null and falls back to full scan when $1 is NULL.
            assertConditionalBindCounts("SELECT count(*) " + Y_JOINS + " WHERE t0.ts >= $1 AND t0.ts <= $2",
                    BindVarTuple.ok("NULL", "count\n1\n", s -> {
                        s.setStr(0, null);
                        s.setStr(1, null);
                    }),
                    BindVarTuple.ok("r1 and r2", "count\n6\n", s -> {
                        s.setStr(0, "2024-01-05");
                        s.setStr(1, "2024-01-05T02:00:00.000000Z");
                    }),
                    BindVarTuple.ok("NULL lo, non-null hi", "count\n0\n", s -> {
                        s.setStr(0, null);
                        s.setStr(1, "2024-01-05T02:00:00.000000Z");
                    }),
                    BindVarTuple.ok("non-null lo, NULL hi", "count\n0\n", s -> {
                        s.setStr(0, "2024-01-05");
                        s.setStr(1, null);
                    })
            );
            // ts < $1 rejects the NULL of a NULL-extended row for every STRING value, so it filters the scan with
            // c != 1 along and no guard: r2 and r3 three times each
            assertBindCounts("SELECT count(*) " + Y_JOINS + " WHERE t0.c != 1 AND t0.ts < $1", true,
                    BindVarTuple.ok("2024-01-06", "count\n6\n", s -> s.setStr(0, "2024-01-06")),
                    BindVarTuple.ok("NULL", "count\n0\n", s -> s.setStr(0, null))
            );
            // BETWEEN rejects NULL whatever the bounds, and parses STRING bounds as the cursor opens
            assertBindCounts("SELECT count(*) " + Y_JOINS + " WHERE t0.ts BETWEEN $1 AND $2", true,
                    BindVarTuple.ok("day", "count\n9\n", s -> {
                        s.setStr(0, "2024-01-05");
                        s.setStr(1, "2024-01-05T23:59:00.000000Z");
                    }),
                    BindVarTuple.ok("NULL", "count\n0\n", s -> {
                        s.setStr(0, null);
                        s.setStr(1, null);
                    })
            );
        });
    }

    @Test
    public void testBooleanColumnsNamedAsOperators() throws Exception {
        // A BOOLEAN column named "between", "in", "and", "or" or "not" reads as a column, not as the operator.
        // The NULL row of tb holds false, so a copy of the column filters the scan. t2 row 0 matches the true
        // row of tb three times over t1; the false row, and the NULL rows of t2 rows 2 and 9, fail it, and pass
        // NOT. NOT holds on the NULL row, so only tb.k < 1, which does not, takes it along to the scan: the
        // false row has k 1, so no row remains. Every tb row matches a t2 row, so the FULL join returns the
        // rows of the RIGHT join. The unqualified "and", "or" and "not" still fail in SqlOptimiser, see #8633.
        assertMemoryLeak(() -> {
            createJoinedTables();
            execute("CREATE TABLE tb (k INT, \"between\" BOOLEAN, \"in\" BOOLEAN, \"and\" BOOLEAN, \"or\" BOOLEAN, \"not\" BOOLEAN)");
            execute("INSERT INTO tb VALUES (0, true, true, true, true, true), (1, false, false, false, false, false)");
            for (String column : new String[]{
                    "\"between\"", "tb.\"between\"", "\"in\"", "tb.\"in\"", "tb.\"and\"", "tb.\"AND\"", "tb.\"or\"", "tb.\"not\""
            }) {
                assertCount("SELECT count(*) FROM tb WHERE " + column, 1);
                assertCount("SELECT count(*) FROM tb WHERE NOT " + column, 1);
                for (String join : new String[]{"RIGHT", "FULL"}) {
                    final String joins = "SELECT count(*) FROM tb CROSS JOIN t1 " + join + " JOIN t2 ON t2.k = tb.k WHERE ";
                    assertScanFilteredCount(joins + column, 3, true);
                    assertScanFilteredCount(joins + "NOT " + column, 5, false);
                    assertScanFilteredCount(joins + "NOT " + column + " AND tb.k < 1", 0, true);
                }
            }
        });
    }

    @Test
    public void testCharNumericWideningInequality() throws Exception {
        // CHAR '\0' throws ImplicitCastException when implicitly widened to a numeric type in < or >.
        // Strict inequalities with CHAR operands (or eager other operands that widen CHAR) must not
        // bypass evaluateOnNullRecord() to downgrade RIGHT/FULL joins or copy filters onto the scan.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE a (id INT, ch CHAR, s VARCHAR)");
            execute("INSERT INTO a VALUES (1, '1', '1'), (2, '5', '5')");
            execute("CREATE TABLE b (id INT)");
            execute("INSERT INTO b VALUES (1), (2), (3)");

            final String[] throwingQueries = {
                    "SELECT a.id, a.ch, b.id FROM a RIGHT JOIN b ON a.id = b.id WHERE a.ch < 9",
                    "SELECT a.id, a.ch, b.id FROM a RIGHT JOIN b ON a.id = b.id WHERE a.ch > 0",
                    "SELECT a.id, a.ch, b.id FROM a RIGHT JOIN b ON a.id = b.id WHERE 9 > a.ch",
                    "SELECT a.id, a.ch, b.id FROM a RIGHT JOIN b ON a.id = b.id WHERE coalesce(a.ch, a.ch) < 9",
                    "SELECT a.id, a.s, b.id FROM a RIGHT JOIN b ON a.id = b.id WHERE a.s::char < 9",
                    "SELECT a.id, a.ch, b.id FROM a RIGHT JOIN b ON a.id = b.id WHERE a.ch < 9L",
                    "SELECT a.id, a.ch, b.id FROM a RIGHT JOIN b ON a.id = b.id WHERE a.ch < 9.5",
                    "SELECT a.id, a.ch, b.id FROM a RIGHT JOIN b ON a.id = b.id WHERE a.ch < 9::byte",
                    "SELECT a.id, a.ch, b.id FROM a RIGHT JOIN b ON a.id = b.id WHERE a.id < a.ch",
                    "SELECT a.id, a.ch, b.id FROM a RIGHT JOIN b ON a.id = b.id WHERE (a.id + 1) < a.ch",
                    "SELECT a.id, a.s, b.id FROM a RIGHT JOIN b ON a.id = b.id WHERE a.id < a.s::char",
                    "SELECT a.id, a.ch, b.id FROM a FULL JOIN b ON a.id = b.id WHERE a.ch < 9",
                    "SELECT a.id, a.ch, b.id FROM a FULL JOIN b ON a.id = b.id WHERE coalesce(a.ch, a.ch) < 9"
            };
            for (String sql : throwingQueries) {
                try (RecordCursorFactory factory = select(sql); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    while (cursor.hasNext()) {
                        // force evaluation
                    }
                    Assert.fail("Expected ImplicitCastException for: " + sql);
                } catch (ImplicitCastException expected) {
                    // expected on NULL-extended '\0' row
                }
            }

            // INT bind variable on CHAR < $1 must keep RIGHT JOIN and throw ImplicitCastException
            bindVariableService.clear();
            bindVariableService.setInt(0, 9);
            for (String sql : new String[]{
                    "SELECT a.id, a.ch, b.id FROM a RIGHT JOIN b ON a.id = b.id WHERE a.ch < $1",
                    "SELECT a.id, a.ch, b.id FROM a RIGHT JOIN b ON a.id = b.id WHERE coalesce(a.ch, a.ch) < $1",
                    "SELECT a.id, a.s, b.id FROM a RIGHT JOIN b ON a.id = b.id WHERE a.s::char < $1"
            }) {
                try (RecordCursorFactory factory = select(sql); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    while (cursor.hasNext()) {
                        // force evaluation
                    }
                    Assert.fail("Expected ImplicitCastException for: " + sql);
                } catch (ImplicitCastException expected) {
                    // expected
                }
            }

            // Quoted inconvertible constant and CHAR bind variables on INT < ... must also fail
            // even when a is empty
            execute("CREATE TABLE a_empty (id INT)");
            try (
                    RecordCursorFactory factory = select("SELECT a_empty.id, b.id FROM a_empty RIGHT JOIN b ON a_empty.id = b.id WHERE a_empty.id < 'notanint'");
                    RecordCursor cursor = factory.getCursor(sqlExecutionContext)
            ) {
                while (cursor.hasNext()) {
                    // force evaluation
                }
                Assert.fail("Expected ImplicitCastException for a_empty.id < 'notanint'");
            } catch (ImplicitCastException expected) {
                // expected
            }

            bindVariableService.clear();
            bindVariableService.setChar(0, 'x');
            for (String sql : new String[]{
                    "SELECT a_empty.id, b.id FROM a_empty RIGHT JOIN b ON a_empty.id = b.id WHERE a_empty.id < $1",
                    "SELECT a_empty.id, b.id FROM a_empty RIGHT JOIN b ON a_empty.id = b.id WHERE (a_empty.id + 1) < $1"
            }) {
                try (RecordCursorFactory factory = select(sql); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    while (cursor.hasNext()) {
                        // force evaluation
                    }
                    Assert.fail("Expected ImplicitCastException for CHAR bind: " + sql);
                } catch (ImplicitCastException expected) {
                    // expected
                }
            }

            // Valid CHAR-vs-CHAR inequality still delegates to evaluateOnNullRecord() and optimizes
            assertQuery("SELECT a.id, a.ch, b.id FROM a RIGHT JOIN b ON a.id = b.id WHERE a.ch < '9' ORDER BY a.id")
                    .noLeakCheck()
                    .withPlanContaining("Hash Join Light", "filter: ch<'9'")
                    .withBatchPlanContaining("Hash Join", "filter: a.ch < '9'")
                    .withBatchPlanNotContaining("Hash Right Join")
                    .returns("""
                            id\tch\tid1
                            1\t1\t1
                            2\t5\t2
                            """);

            // Converse: all b rows match digit rows of a while an unmatched a row holds ch IS NULL ('\0').
            // Because ch < 9 is not copied onto a's scan, the unmatched '\0' row never reaches the filter.
            execute("DROP TABLE a");
            execute("DROP TABLE b");
            execute("CREATE TABLE a (id INT, ch CHAR, s VARCHAR)");
            execute("INSERT INTO a VALUES (1, '1', '1'), (2, '5', '5'), (99, NULL, NULL)");
            execute("CREATE TABLE b (id INT)");
            execute("INSERT INTO b VALUES (1), (2)");

            final String twoRows = """
                    id\tch\tid1
                    1\t1\t1
                    2\t5\t2
                    """;
            for (String sql : new String[]{
                    "SELECT a.id, a.ch, b.id FROM a RIGHT JOIN b ON a.id = b.id WHERE a.ch < 9 ORDER BY a.id",
                    "SELECT a.id, a.ch, b.id FROM a RIGHT JOIN b ON a.id = b.id WHERE coalesce(a.ch, a.ch) < 9 ORDER BY a.id"
            }) {
                assertQuery(sql)
                        .noLeakCheck()
                        .withPlanContaining("Hash Right Outer Join Light")
                        .withBatchPlanContaining("Hash Right Join")
                        .returns(twoRows);
            }
            for (String sql : new String[]{
                    "SELECT a.id, a.ch, b.id FROM a RIGHT JOIN b ON a.id = b.id WHERE a.id < a.ch ORDER BY a.id",
                    "SELECT a.id, a.ch, b.id FROM a RIGHT JOIN b ON a.id = b.id WHERE (a.id + 1) < a.ch ORDER BY a.id"
            }) {
                assertQuery(sql)
                        .noLeakCheck()
                        .withPlanContaining("Hash Right Outer Join Light")
                        .withBatchPlanContaining("Hash Right Join")
                        .returns("""
                                id\tch\tid1
                                2\t5\t2
                                """);
            }
            bindVariableService.clear();
            bindVariableService.setInt(0, 9);
            assertQuery("SELECT a.id, a.ch, b.id FROM a RIGHT JOIN b ON a.id = b.id WHERE a.ch < $1 ORDER BY a.id")
                    .noLeakCheck()
                    .withPlanContaining("Hash Right Outer Join Light")
                    .withPlanNotContaining("Conditional Filter")
                    .withBatchPlanContaining("Hash Right Join")
                    .withBatchPlanNotContaining("Conditional Filter")
                    .returns(twoRows);
        });
    }

    @Test
    public void testColumnAddedAfterData() throws Exception {
        // the rows written before ADD COLUMN read NULL in c
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t0 (k INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO t0 VALUES (0, '2024-01-05T01:00:00.000000Z'), (1, '2024-01-05T02:00:00.000000Z')");
            execute("ALTER TABLE t0 ADD COLUMN c INT");
            execute("INSERT INTO t0 VALUES (2, '2024-01-05T03:00:00.000000Z', 1)");
            createJoinedTables();
            assertScanFilteredCount("SELECT count(*) " + Y_JOINS + " WHERE t0.c = 1", 3, true);
            // k 0 and k 1 three times each, and the NULL row of t2 row 9
            assertScanFilteredCount("SELECT count(*) " + Y_JOINS + " WHERE t0.c IS NULL", 7, false);
        });
    }

    @Test
    public void testColumnTypes() throws Exception {
        assertMemoryLeak(() -> assertColumnTypes("x"));
    }

    @Test
    public void testColumnTypesNamedAnd() throws Exception {
        // a column named "and" reads as a column, not as the AND operator, in the WHERE of t0, after the join
        // and in the copy that filters the scan of t0
        assertMemoryLeak(() -> assertColumnTypes("\"and\""));
    }

    @Test
    public void testConstantPredicates() throws Exception {
        // over shape Y; whether the scan carries a copy decides the count only when the copy is
        // wrong, so each case asserts both
        assertMemoryLeak(() -> {
            createTables();
            assertScanFilteredCount("SELECT count(*) " + Y_JOINS + " WHERE t0.c = 1", 3, true);
            // NULL != 1 is true in QuestDB: r2, r3 three times each and the NULL row. A copy would
            // remove r1, and t2 row 0 would become a NULL row that passes: 8.
            assertScanFilteredCount("SELECT count(*) " + Y_JOINS + " WHERE t0.c != 1", 7, false);
            // r3 three times and the NULL row. A copy would make t2 rows 0 and 1 NULL rows: 6.
            assertScanFilteredCount("SELECT count(*) " + Y_JOINS + " WHERE t0.c IS NULL", 4, false);
            assertScanFilteredCount("SELECT count(*) " + Y_JOINS + " WHERE t0.c IS NOT NULL", 6, true);
            assertScanFilteredCount("SELECT count(*) " + Y_JOINS + " WHERE t0.c = NULL", 4, false);
            // r1, r3 three times each, and the NULL row
            assertScanFilteredCount("SELECT count(*) " + Y_JOINS + " WHERE coalesce(t0.c, 1) = 1", 7, false);
            // the smallest INT value, MIN+1, keeps every non-NULL c
            assertScanFilteredCount("SELECT count(*) " + Y_JOINS + " WHERE t0.c > -2_147_483_647", 6, true);
            assertScanFilteredCount("SELECT count(*) " + Y_JOINS + " WHERE t0.c IN (1, 2)", 6, true);
            assertScanFilteredCount("SELECT count(*) " + Y_JOINS + " WHERE t0.c BETWEEN 1 AND 2", 6, true);
            assertScanFilteredCount("SELECT count(*) " + Y_JOINS + " WHERE t0.c::string ~ '^1$'", 3, true);
            assertScanFilteredCount("SELECT count(*) " + Y_JOINS + " WHERE NOT (t0.c = 1)", 7, false);
            assertScanFilteredCount("SELECT count(*) " + Y_JOINS + " WHERE t0.c = 1 + 0", 3, true);
            // the other operand of < and > may be a column of the table: r1 (1 > 0) and r2 (2 > 1)
            assertScanFilteredCount("SELECT count(*) " + Y_JOINS + " WHERE t0.c > t0.k", 6, true);
            assertScanFilteredCount("SELECT count(*) " + Y_JOINS + " WHERE t0.k < t0.c", 6, true);
            // the other operand of < and > may come first
            assertScanFilteredCount("SELECT count(*) " + Y_JOINS + " WHERE -1 < t0.c", 6, true);
            // a function of the column with more arguments: a day after r1, r2 and r3 is past 02:30
            assertScanFilteredCount("SELECT count(*) " + Y_JOINS + " WHERE dateadd('d', 1, t0.ts) > '2024-01-05T02:30'", 9, true);
            // a conjunct that reads two columns is false on the NULL row, where both are NULL: r1 three
            // times, and coalesce(NULL, NULL, 5) is not 1
            assertScanFilteredCount("SELECT count(*) " + Y_JOINS + " WHERE coalesce(t0.c, t0.k, 5) = 1", 3, true);
            // r1 (1 - 0) and r2 (2 - 1) three times each, and NULL - NULL is not 1
            assertScanFilteredCount("SELECT count(*) " + Y_JOINS + " WHERE t0.c - t0.k = 1", 6, true);
            // a sub-query is evaluated once more per scan, so it gets no copy
            assertScanFilteredCount("SELECT count(*) " + Y_JOINS + " WHERE t0.s IN (SELECT 'a'::varchar FROM long_sequence(1))", 3, false);
            assertScanFilteredCount("SELECT count(*) " + Y_JOINS + " WHERE t0.c = (SELECT 1 FROM long_sequence(1))", 3, false);
        });
    }

    @Test
    public void testCrossJoinPrefixSubQueryAndCte() throws Exception {
        // the outer WHERE moves into the join level after its join pass, through
        // moveWhereInsideSubQueries: r1, r2 and r3 twice each
        assertMemoryLeak(() -> {
            createTables();
            final String subQuery = "SELECT count(*) FROM (SELECT t0.c, t0.ts " + X_JOINS + ") WHERE ts IN '2024-01-05'";
            assertQuery(subQuery)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withPlanContaining("Hash Join Light", "Interval forward scan on: t0")
                    .withPlanNotContaining("Filter filter: t0.ts")
                    .withBatchPlanContaining("Hash Join", "Interval Scan | t0")
                    .withBatchPlanNotContaining("Hash Right Join", "Filter")
                    .returns("count\n6\n");
            assertQuery("WITH j AS (SELECT t0.c, t0.ts " + X_JOINS + ") SELECT count(*) FROM j WHERE ts IN '2024-01-05'")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withPlanContaining("Interval forward scan on: t0")
                    .withBatchPlanContaining("Interval Scan | t0")
                    .returns("count\n6\n");
            // ts > $1 is false on the NULL row whatever the value: r2, r3 and r4 twice each
            bindVariableService.clear();
            bindVariableService.setStr(0, "2024-01-05T01:30:00.000000Z");
            final String bindSubQuery = "SELECT count(*) FROM (SELECT t0.c, t0.ts " + X_JOINS + ") WHERE ts > $1";
            assertQuery(bindSubQuery)
                    .noLeakCheck()
                    .withBatchPlanContaining("Interval Scan | t0")
                    .assertsPlanContaining("Interval forward scan on: t0");
            assertQuery(bindSubQuery)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .assertBinds(cases(
                            BindVarTuple.ok("01:30", "count\n6\n", s -> s.setStr(0, "2024-01-05T01:30:00.000000Z")),
                            BindVarTuple.ok("NULL", "count\n0\n", s -> s.setStr(0, null))
                    ));
            // c != 1 alone is true on NULL, so the sub-query form copies nothing either:
            // r2, r3 twice each, and the NULL rows of t2 rows 2 and 9
            assertQuery("SELECT count(*) FROM (SELECT t0.c, t0.ts " + X_JOINS + ") WHERE c != 1")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withPlanNotContaining("filter: c!=1")
                    .withBatchPlanContaining("Hash Right Join", "1 - filter: t0.c != 1")
                    .withBatchPlanMatching("(?s)\\|\\s+\\d+ \\|[^\\n]*Table Scan\\s*\\| t0\\s*\\|")
                    .returns("count\n6\n");
            // a stable conjunct on a sub-query column whose expression is computed stays at the
            // sub-query: r1 twice
            assertQuery("SELECT count(*) FROM (SELECT t0.c + 1 c1, t0.ts " + X_JOINS + ") WHERE c1 = 2 AND ts IN '2024-01-05'")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withPlanContaining("Interval forward scan on: t0")
                    .withBatchPlanContaining("Interval Scan | t0")
                    .returns("count\n2\n");
        });
    }

    @Test
    public void testCursorComparison() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE a (k INT, i INT, l LONG, d DOUBLE, st STRING, v VARCHAR, sy SYMBOL, t TIMESTAMP)");
            execute("""
                    INSERT INTO a VALUES
                    (1, 1, 1, 1.0, 'a', 'a', 'a', '2024-01-01'),
                    (2, 2, 2, 2.0, 'b', 'b', 'b', '2024-01-02'),
                    (3, 3, 3, 3.0, 'c', 'c', 'c', '2024-01-03'),
                    (4, NULL, NULL, NULL, NULL, NULL, NULL, NULL)
                    """);
            execute("CREATE TABLE b (k INT)");
            execute("INSERT INTO b VALUES (1), (2), (3), (4), (9)");
            // the sub-query returns the value of the second row, NULL, or no row, which compares as NULL
            for (String column : new String[]{"i", "l", "d", "st", "v", "sy", "t"}) {
                for (String operator : new String[]{"=", "!=", "<", "<=", ">", ">="}) {
                    for (String filter : new String[]{"k = 2", "k = 4", "k = 5"}) {
                        final String value = "(SELECT " + column + " FROM a WHERE " + filter + ")";
                        for (String join : new String[]{"RIGHT", "FULL"}) {
                            final String joins = " FROM a " + join + " JOIN b ON b.k = a.k";
                            assertSqlCursors(
                                    "SELECT ak, bk FROM (SELECT a.k ak, b.k bk, a." + column + joins + " LIMIT 1_000_000_000) WHERE "
                                            + column + ' ' + operator + ' ' + value + " ORDER BY ak, bk",
                                    "SELECT a.k ak, b.k bk" + joins + " WHERE a." + column + ' ' + operator + ' ' + value + " ORDER BY ak, bk"
                            );
                        }
                    }
                }
            }
        });
    }

    @Test
    public void testDataShapes() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            // the interval sits on the partition boundary: r4 twice
            assertIntervalScanCount("SELECT count(*) " + X_JOINS + " WHERE t0.ts IN '2024-01-06'", 2);
            // r3 and r4, twice each
            assertIntervalScanCount("SELECT count(*) " + X_JOINS + " WHERE t0.ts BETWEEN '2024-01-05T03:00' AND '2024-01-06T01:00'", 4);
            // an empty t2: the RIGHT join returns nothing, the FULL join the prefix rows that pass,
            // r1, r2 and r3 three times each
            execute("TRUNCATE TABLE t2");
            assertIntervalScanCount("SELECT count(*) " + X_JOINS + " WHERE t0.ts IN '2024-01-05'", 0);
            assertIntervalScanCount("SELECT count(*) " + X_FULL_JOINS + " WHERE t0.ts IN '2024-01-05'", 9);
            execute("INSERT INTO t2 VALUES (0), (1), (2), (9)");
            // an all-NULL c
            execute("UPDATE t0 SET c = NULL");
            assertScanFilteredCount("SELECT count(*) " + Y_JOINS + " WHERE t0.c = 1", 0, true);
            // a single row in t0, r1: matched with t2 rows 0 and 1
            execute("TRUNCATE TABLE t0");
            execute("INSERT INTO t0 VALUES (1, 0, 'a', '2024-01-05T01:00:00.000000Z')");
            assertIntervalScanCount("SELECT count(*) " + X_JOINS + " WHERE t0.ts IN '2024-01-05'", 2);
            // an empty t0: every t2 row becomes a NULL row, which the filter drops
            execute("TRUNCATE TABLE t0");
            assertIntervalScanCount("SELECT count(*) " + X_JOINS + " WHERE t0.ts IN '2024-01-05'", 0);
            assertScanFilteredCount("SELECT count(*) " + Y_JOINS + " WHERE t0.c = 1", 0, true);
        });
    }

    @Test
    public void testDoubleInfinityAgainstNaNBindVariable() throws Exception {
        // c > 0 rejects the NULL row and takes d >= $1 along. Java compares DOUBLE NULL as equal to
        // any other NULL, and +Infinity reads as NULL, so +Infinity >= NaN holds. With JIT on, the
        // scan copy decides as the plain WHERE under JIT does, and the post-join filter keeps what
        // it keeps. Rows: (c 1, d +Infinity, k 0), (c 1, d 1.0, k 1) and (NULL, NULL, k 2).
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t0 (c INT, d DOUBLE, k INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO t0 VALUES (1, 1.0 / 0, 0, '2024-01-05T01:00:00.000000Z'), (1, 1.0, 1, '2024-01-05T02:00:00.000000Z'),"
                    + " (NULL, NULL, 2, '2024-01-05T03:00:00.000000Z')");
            createJoinedTables();
            final String sql = "SELECT count(*) " + Y_JOINS + " WHERE t0.c > 0 AND t0.d >= $1";
            final String plainSql = "SELECT count(*) FROM t0 WHERE c > 0 AND d >= $1";
            final int callerJitMode = sqlExecutionContext.getJitMode();
            try {
                sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_DISABLED);
                // the +Infinity row three times; 1.0 >= NaN is false and NULL > 0 is false
                assertBindCounts(sql, true, BindVarTuple.ok("NaN", "count\n3\n", s -> s.setDouble(0, Double.NaN)));
                sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_ENABLED);
                bindVariableService.clear();
                bindVariableService.setDouble(0, Double.NaN);
                sink.clear();
                printSql(plainSql);
                final long plainCount = Long.parseLong(sink.toString().substring("count\n".length()).trim());
                assertBindCounts(sql, true, BindVarTuple.ok("NaN", "count\n" + (3 * plainCount) + "\n", s -> s.setDouble(0, Double.NaN)));
            } finally {
                sqlExecutionContext.setJitMode(callerJitMode);
            }
        });
    }

    @Test
    public void testErrors() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            // 'abc' is no INT, so c = 'abc' is false on every row, the NULL row included, and the joins are
            // empty
            assertQuery("SELECT count(*) " + Y_JOINS + " WHERE t0.c = 'abc'")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withPlan("""
                            Count
                                Empty table
                            """)
                    .withBatchPlan("""
                            -------------------------------
                            | Id | Operation    | Workers |
                            -------------------------------
                            |  0 | Group By     |       1 |
                            |  1 | └─Empty Scan |       1 |
                            -------------------------------
                            
                              0 - values: [count()]
                            """)
                    .returns("count\n0\n");
            // the regex does not compile, so no copy is made and the error is the one that the
            // post-join filter reports, at the pattern
            final String badRegex = "SELECT count(*) " + Y_JOINS + " WHERE t0.s ~ '['";
            assertException(badRegex, badRegex.indexOf("'['") + 1, "Unclosed character class");
            // a function that does not exist fails at its position, whether the copy is made or not
            final String unknownFunction = "SELECT count(*) " + Y_JOINS + " WHERE t0.c = undefined_function(1)";
            assertException(unknownFunction, unknownFunction.indexOf("undefined_function"), "unknown function name: undefined_function");
            // BETWEEN written as a function with two arguments fails in the parser
            final String betweenCall = "SELECT count(*) " + Y_JOINS + " WHERE between(t0.c, 1)";
            assertException(betweenCall, betweenCall.indexOf("between"), "too few arguments for 'between' [found=2,expected=3]");
            // the copy converts the bind value at the scan, as a plain WHERE c > $1 does
            final String bindSql = "SELECT count(*) " + Y_JOINS + " WHERE t0.c > $1";
            bindVariableService.clear();
            bindVariableService.setStr(0, "abc");
            assertException(bindSql, 0, "inconvertible value: `abc` [STRING -> INT]");
            // with an empty t2, the downgraded Hash Join Light short-circuits before opening t0
            // and returns 0 rows without evaluating the scan filter on t0
            execute("TRUNCATE TABLE t2");
            bindVariableService.clear();
            bindVariableService.setStr(0, "abc");
            assertQuery(bindSql)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("count\n0\n");
            execute("INSERT INTO t2 VALUES (0), (1), (2), (9)");
            // the same compiled query after TRUNCATE and INSERT
            assertQuery("SELECT count(*) " + Y_JOINS + " WHERE t0.c = 1")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .mutateWith("TRUNCATE TABLE t0")
                    .returns("count\n3\n", "count\n0\n");
            assertQuery("SELECT count(*) " + Y_JOINS + " WHERE t0.c = 1")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .mutateWith("INSERT INTO t0 VALUES (1, 0, 'a', '2024-01-05T01:00:00.000000Z'), (1, 1, 'b', '2024-01-05T02:00:00.000000Z')")
                    .returns("count\n0\n", "count\n6\n");
            // a dropped column fails at its position
            execute("ALTER TABLE t0 DROP COLUMN c");
            final String dropped = "SELECT count(*) " + Y_JOINS + " WHERE t0.c = 1";
            assertException(dropped, dropped.indexOf("t0.c"), "Invalid column: t0.c");
            // the table still answers a plain SELECT
            assertQuery("SELECT k, s FROM t0")
                    .noLeakCheck()
                    .expectSize()
                    .returns("k\ts\n0\ta\n1\tb\n");
        });
    }

    @Test
    public void testExecutionModes() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            final int callerJitMode = sqlExecutionContext.getJitMode();
            try {
                for (int jitMode : new int[]{SqlJitMode.JIT_MODE_DISABLED, SqlJitMode.JIT_MODE_ENABLED}) {
                    for (boolean isParallel : new boolean[]{false, true}) {
                        sqlExecutionContext.setJitMode(jitMode);
                        sqlExecutionContext.setParallelFilterEnabled(isParallel);
                        assertIntervalScanCount("SELECT count(*) " + X_JOINS + " WHERE t0.ts IN '2024-01-05'", 6);
                        assertIntervalScanCount("SELECT count(*) " + X_FULL_JOINS + " WHERE t0.ts IN '2024-01-05'", 9);
                        bindVariableService.clear();
                        bindVariableService.setStr(0, "2024-01-05T01:30:00.000000Z");
                        assertIntervalScanCount("SELECT count(*) " + Y_JOINS + " WHERE t0.ts > $1", 6);
                        final String filterPlan = !isParallel
                                ? "Filter filter: c=1"
                                : jitMode == SqlJitMode.JIT_MODE_ENABLED ? "Async JIT Filter" : "Async Filter";
                        assertQuery("SELECT count(*) " + Y_JOINS + " WHERE t0.c = 1")
                                .noLeakCheck()
                                .noRandomAccess()
                                .expectSize()
                                .withPlanContaining("Hash Join Light", filterPlan, "filter: c=1")
                                .withPlanNotContaining("Filter filter: t0.c=1")
                                .withBatchPlanContaining("Hash Join", "filter: t0.c = 1")
                                .withBatchPlanNotContaining("Hash Right Join", "└─Filter")
                                .returns("count\n3\n");
                    }
                }
            } finally {
                sqlExecutionContext.setJitMode(callerJitMode);
                sqlExecutionContext.setParallelFilterEnabled(configuration.isSqlParallelFilterEnabled());
            }
        });
    }

    @Test
    public void testExpressionShapes() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE a (id INT, x INT, y INT, flag BOOLEAN, b BYTE, sh SHORT, s STRING, ts TIMESTAMP)");
            execute("INSERT INTO a VALUES (1, 10, 20, true, 1::BYTE, 1::SHORT, 'abc', '2024-01-01')");
            execute("CREATE TABLE b (id INT, k INT)");
            execute("INSERT INTO b VALUES (1, 10), (2, 20)");
            final String matched = "id\tk\n1\t10\n";
            final String unmatched = "id\tk\nnull\t20\n";
            final String both = "id\tk\n1\t10\nnull\t20\n";
            final String none = "id\tk\n";
            // {predicate, rows, the join after the reduction}
            final String[][] cases = {
                    {"a.x IN (1, 2 + 8, 3 + 4)", matched, ""},
                    {"a.x IN (1, 2 + 8, NULL)", both, "Right"},
                    {"a.x NOT IN (1, 2)", both, "Right"},
                    {"a.x > (1 + 8)", matched, ""},
                    {"a.x + 1 = abs(11)", matched, ""},
                    {"(a.x + 1) > length('abc')", matched, ""},
                    {"dateadd('s', 1, a.ts) < now()", matched, ""},
                    {"a.x = CASE WHEN 1 = 2 THEN 5 ELSE 10 END", matched, ""},
                    {"CASE WHEN a.x = 10 THEN 1 ELSE 0 END = 0", unmatched, "Right"},
                    {"CASE WHEN a.x = 10 THEN 1 ELSE 0 END = 1", matched, ""},
                    {"CASE WHEN a.x >= (SELECT k FROM b LIMIT 1) THEN 1 ELSE 0 END > 0", matched, "Right"},
                    {"(a.x >= (SELECT k FROM b LIMIT 1)) OR a.x = 10", matched, "Right"},
                    {"coalesce(a.x, 1_000) BETWEEN (1 + 0) AND (2_000 + 0)", both, "Right"},
                    {"coalesce(a.x, 0) BETWEEN 1 AND 2_000", matched, ""},
                    {"md5(a.s) IS NOT NULL AND sha256(a.s) IS NOT NULL", matched, ""},
                    {"a.flag = false AND a.b = 0 AND a.sh = 0", unmatched, "Right"},
                    {"a.flag = true", matched, ""},
                    {"a.x > 0 AND a.y = 21", none, ""},
            };
            for (String[] testCase : cases) {
                final String sql = "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.id WHERE " + testCase[0] + " ORDER BY k";
                Assert.assertEquals(sql, testCase[2], outerJoinsOf(sql));
                assertQuery(sql).noLeakCheck().inferRandomAccess().sizeMayVary().returns(testCase[1]);
            }
            final String prefix = "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.id WHERE ";
            assertExceptionNoLeakCheck(prefix + "a.flag = ('a' ~ '[')", 75, "Unclosed character class");
            assertExceptionNoLeakCheck(prefix + "a.s ~ '['", 65, "Unclosed character class");
            assertExceptionNoLeakCheck(prefix + "a.x + 1", 62, "boolean expression expected");
        });
    }

    @Test
    public void testFallibleBindVariables() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            final String error = "inconvertible value: `bad` [STRING -> INT]";
            // t1 5 matches no row of t0, so c and k are NULL in its row
            for (String join : new String[]{"RIGHT", "FULL"}) {
                final String sql = "SELECT t0.c, t0.k, t1.k k1 FROM t0 " + join + " JOIN t1 ON t1.k = t0.k WHERE t0.c = $1 AND t0.k = $2 ORDER BY t0.k";
                bindVariableService.clear();
                bindVariableService.setStr(0, "1");
                bindVariableService.setStr(1, "0");
                assertQuery(sql)
                        .noLeakCheck()
                        .assertBinds(cases(
                                bindStrings("1", "0", "c\tk\tk1\n1\t0\t0\n"),
                                BindVarTuple.fails("bad, 0", error, s -> {
                                    s.setStr(0, "bad");
                                    s.setStr(1, "0");
                                }),
                                bindStrings("2", "1", "c\tk\tk1\n2\t1\t1\n"),
                                BindVarTuple.fails("1, bad", error, s -> {
                                    s.setStr(0, "1");
                                    s.setStr(1, "bad");
                                }),
                                BindVarTuple.fails("bad, bad", error, s -> {
                                    s.setStr(0, "bad");
                                    s.setStr(1, "bad");
                                }),
                                bindStrings(null, null, "c\tk\tk1\nnull\tnull\t5\n"),
                                bindStrings("1", null, "c\tk\tk1\n"),
                                bindStrings("1", "0", "c\tk\tk1\n1\t0\t0\n")
                        ));
            }
        });
    }

    @Test
    public void testFloatToleranceBindVariable() throws Exception {
        // JIT compares FLOAT with FLOAT_EPSILON, wider than the Java filter's DOUBLE_TOLERANCE, so
        // JIT reads 1e-10 > 0 as false and Java as true. With JIT on, a row survives only when the
        // JIT scan copy and the Java post-join filter both keep it, so the count follows the plain
        // WHERE under JIT. Rows: (f 1e-10, k 0), (f 5, k 1) and (NULL, k 2).
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t0 (f FLOAT, k INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO t0 VALUES (1e-10, 0, '2024-01-05T01:00:00.000000Z'), (5, 1, '2024-01-05T02:00:00.000000Z'),"
                    + " (NULL, 2, '2024-01-05T03:00:00.000000Z')");
            createJoinedTables();
            final String sql = "SELECT count(*) " + Y_JOINS + " WHERE t0.f > $1";
            final int callerJitMode = sqlExecutionContext.getJitMode();
            try {
                sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_DISABLED);
                // f 1e-10 and f 5, three times each
                assertBindCounts(sql, true, BindVarTuple.ok("0", "count\n6\n", s -> s.setFloat(0, 0)));
                sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_ENABLED);
                if (isBatchEngine()) {
                    // The batch native kernel evaluates FLOAT comparisons without legacy JIT's wider
                    // FLOAT_EPSILON, so 1e-10 > 0 stays true under both plain WHERE and the join.
                    assertQuery("SELECT count(*) FROM t0 WHERE f > $1")
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .assertBinds(cases(BindVarTuple.ok("0", "count\n2\n", s -> s.setFloat(0, 0))));
                    assertBindCounts(sql, true, BindVarTuple.ok("0", "count\n6\n", s -> s.setFloat(0, 0)));
                } else {
                    // the plain WHERE under JIT keeps only f 5
                    assertQuery("SELECT count(*) FROM t0 WHERE f > $1")
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .assertBinds(cases(BindVarTuple.ok("0", "count\n1\n", s -> s.setFloat(0, 0))));
                    assertBindCounts(sql, true, BindVarTuple.ok("0", "count\n3\n", s -> s.setFloat(0, 0)));
                }
            } finally {
                sqlExecutionContext.setJitMode(callerJitMode);
            }
        });
    }

    @Test
    public void testFullJoinIntervalScan() throws Exception {
        // t0 x t1 rows with t1 row 5 match no t2 row and stay once each: r1, r2 and r3 with t2
        // rows 0 and 1, and with t1 row 5
        assertMemoryLeak(() -> {
            createTables();
            assertIntervalScanCount("SELECT count(*) " + X_FULL_JOINS + " WHERE t0.ts IN '2024-01-05'", 9);
            // r1 with t1 rows 0, 1 and 5, as in the RIGHT join plus t1 row 5
            assertScanFilteredCount("SELECT count(*) FROM t0 CROSS JOIN t1 FULL JOIN t2 ON t2.k = t1.k WHERE t0.k = 0", 3, true);
            assertScanFilteredCount("SELECT count(*) FROM t0 CROSS JOIN t1 FULL JOIN t2 ON t2.k = t1.k WHERE t0.c != 1", 8, false);
        });
    }

    @Test
    public void testGroupByOrderByLimitAndWindow() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            final String where = " WHERE t0.ts IN '2024-01-05'";
            assertQuery("SELECT t2.k, count(*) " + X_JOINS + where + " GROUP BY t2.k ORDER BY t2.k")
                    .noLeakCheck()
                    .expectSize()
                    .withPlanContaining("Interval forward scan on: t0")
                    .withBatchPlanContaining("Interval Scan | t0")
                    .returns("k\tcount\n0\t3\n1\t3\n");
            // NULL sorts first among INT values
            assertQuery("SELECT t0.c, t2.k " + X_JOINS + where + " ORDER BY t2.k, t0.c LIMIT 2")
                    .noLeakCheck()
                    .expectSize()
                    .withPlanContaining("Interval forward scan on: t0")
                    .withBatchPlanContaining("Interval Scan | t0")
                    .returns("c\tk\nnull\t0\n1\t0\n");
            assertQuery("SELECT t0.c, t2.k " + X_JOINS + where + " ORDER BY t2.k, t0.c LIMIT -2")
                    .noLeakCheck()
                    .expectSize()
                    .withPlanContaining("Interval forward scan on: t0")
                    .withBatchPlanContaining("Interval Scan | t0")
                    .returns("c\tk\n1\t1\n2\t1\n");
            assertQuery("SELECT max(rn) FROM (SELECT row_number() OVER () rn " + X_JOINS + where + ")")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withPlanContaining("Interval forward scan on: t0")
                    .withBatchPlanContaining("Interval Scan | t0")
                    .returns("max\n6\n");
        });
    }

    @Test
    public void testIndexedSymbol() throws Exception {
        // s = 'a' keeps r1 (k 0, matched three times) and r4 (k 3, unmatched)
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t0 (c INT, k INT, s SYMBOL INDEX, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            insertT0Rows();
            createJoinedTables();
            assertQuery("SELECT count(*) " + Y_JOINS + " WHERE t0.s = 'a'")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withPlanContaining("Index forward scan on: s")
                    .withBatchPlanContaining("Frame Scan | t0", "filter: s = 'a'")
                    .returns("count\n3\n");
            // ts > $2 rejects the NULL row and takes s = $1 along, which alone accepts NULL for a
            // NULL value
            bindVariableService.clear();
            bindVariableService.setStr(0, "a");
            bindVariableService.setStr(1, "2024-01-05");
            final String sql = "SELECT count(*) " + Y_JOINS + " WHERE t0.s = $1 AND t0.ts > $2";
            assertQuery(sql)
                    .noLeakCheck()
                    .withBatchPlanContaining("Index Scan | t0", "keys: s = $1")
                    .assertsPlanContaining("Index forward scan on: s");
            assertQuery(sql)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .assertBinds(cases(
                            BindVarTuple.ok("a", "count\n3\n", s -> {
                                s.setStr(0, "a");
                                s.setStr(1, "2024-01-05");
                            }),
                            // r3 holds NULL in s; NULL = NULL holds
                            BindVarTuple.ok("NULL", "count\n3\n", s -> {
                                s.setStr(0, null);
                                s.setStr(1, "2024-01-05");
                            })
                    ));
        });
    }

    @Test
    public void testIntervalScan() throws Exception {
        // r1, r2 and r3 match t2 rows 0 and 1 through t1; t2 rows 2 and 9 become NULL rows, which
        // the post-join filter drops, so the RIGHT JOIN runs as its INNER JOIN spelling does, which
        // narrows the scan of t0 to the interval
        assertMemoryLeak(() -> {
            createTables();
            assertQuery("SELECT count(*) " + X_JOINS + " WHERE t0.ts IN '2024-01-05'")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withPlanOf("SELECT count(*) " + X_JOINS.replace("RIGHT JOIN", "JOIN") + " WHERE t0.ts IN '2024-01-05'")
                    .withPlanContaining("Interval forward scan on: t0\n")
                    .withBatchPlanOf("SELECT count(*) " + X_JOINS.replace("RIGHT JOIN", "JOIN") + " WHERE t0.ts IN '2024-01-05'")
                    .withBatchPlanContaining("Interval Scan | t0")
                    .returns("count\n6\n");
        });
    }

    @Test
    public void testLateral() throws Exception {
        // per t2 row o, the inner join rows whose t2.k is o.k: three each for 0 and 1, none for the
        // NULL rows of 2 and 9
        assertMemoryLeak(() -> {
            createTables();
            final String sql = "SELECT o.k, c FROM t2 o, LATERAL (SELECT count(*) c " + X_JOINS
                    + " WHERE t0.ts IN '2024-01-05' AND t2.k = o.k) ORDER BY o.k";
            assertQuery(sql)
                    .noLeakCheck()
                    .returns("k\tc\n0\t3\n1\t3\n2\t0\n9\t0\n");
            assertSqlCursors(
                    "SELECT o.k, c FROM t2 o, LATERAL (SELECT count(*) c FROM (SELECT t0.ts, t2.k k2 " + X_JOINS
                            + " LIMIT 1_000_000_000) WHERE ts IN '2024-01-05' AND k2 = o.k) ORDER BY o.k",
                    sql
            );
        });
    }

    @Test
    public void testLatestBy() throws Exception {
        // the deprecated LATEST BY puts LATEST ON on t0 itself, as the trailing form does
        assertMemoryLeak(() -> {
            createLatestOnTables();
            for (String join : new String[]{"RIGHT", "FULL"}) {
                final String sql = "SELECT count(*) FROM t0 LATEST BY k CROSS JOIN t1 " + join + " JOIN t2 ON t2.k = t1.k WHERE t0.c = 1";
                assertLatestOnFilteredAfterLatestBy(sql, 2);
            }
        });
    }

    @Test
    public void testLatestOnSubQuery() throws Exception {
        // LATEST ON in a sub-query keeps the copy above it, at the sub-query, below the CROSS join
        assertMemoryLeak(() -> {
            createLatestOnTables();
            for (String join : new String[]{"RIGHT", "FULL"}) {
                final String sql = "SELECT count(*) FROM (SELECT * FROM t0 LATEST ON ts PARTITION BY k) t0 CROSS JOIN t1 "
                        + join + " JOIN t2 ON t2.k = t1.k WHERE t0.c = 1";
                assertQuery(sql)
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .withPlanContaining("RIGHT".equals(join) ? "Hash Join Light" : "Hash Left Outer Join Light", "filter: c=1")
                        .withPlanNotContaining("Filter filter: t0.c=1")
                        .withBatchPlanContaining("RIGHT".equals(join) ? "Hash Join" : "Hash Left Join", "Latest By", "filter: c = 1")
                        .withBatchPlanNotContaining("filter: t0.c = 1")
                        .returns("count\n2\n");
            }
            // the WHERE on the LATEST ON key keeps or drops whole partitions, so LATEST ON looks up b alone: b,
            // matched with t2 rows 0 and 1
            assertQuery("SELECT count(*) FROM (SELECT t0.k, t0.c FROM t0 CROSS JOIN t1 RIGHT JOIN t2 ON t2.k = t1.k"
                    + " LATEST ON ts PARTITION BY k) WHERE k = 'b'")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withPlanContaining("LatestByValueDeferredFiltered", "symbolFilter: k='b'")
                    .withPlanNotContaining("Filter filter:")
                    .withBatchPlanContaining("Latest By", "filter: k IN ('b')")
                    .withBatchPlanNotContaining("└─Filter")
                    .returns("count\n2\n");
            execute("CREATE TABLE t0a AS (SELECT * FROM t0 WHERE k = 'a') TIMESTAMP(ts) PARTITION BY DAY");
            for (String join : new String[]{"RIGHT", "FULL"}) {
                assertCount("SELECT count(*) FROM (SELECT * FROM t0a LATEST ON ts PARTITION BY k) t0 CROSS JOIN t1 "
                        + join + " JOIN t2 ON t2.k = t1.k WHERE t0.c = 1", 0);
            }
        });
    }

    @Test
    public void testMaterializedView() throws Exception {
        // c IN (1, 2) keeps r1 and r2 on 2024-01-05 and r4 on 2024-01-06, each matched with t2 rows 0 and
        // 1; the incremental refresh after a new 2024-01-06 row with c 2 adds two more
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t0 (c INT, k INT, s SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            insertT0Rows();
            createJoinedTables();
            execute("CREATE MATERIALIZED VIEW mv WITH BASE t0 AS (SELECT t0.ts, count(*) cnt " + X_JOINS
                    + " WHERE t0.c IN (1, 2) SAMPLE BY 1d)");
            drainWalAndMatViewQueues();
            assertQuery("SELECT ts, cnt FROM mv ORDER BY ts")
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns("ts\tcnt\n2024-01-05T00:00:00.000000Z\t4\n2024-01-06T00:00:00.000000Z\t2\n");
            execute("INSERT INTO t0 VALUES (2, 4, 'b', '2024-01-06T05:00:00.000000Z')");
            drainWalAndMatViewQueues();
            assertQuery("SELECT ts, cnt FROM mv ORDER BY ts")
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns("ts\tcnt\n2024-01-05T00:00:00.000000Z\t4\n2024-01-06T00:00:00.000000Z\t4\n");
        });
    }

    @Test
    public void testMatchesLimitFencedReference() throws Exception {
        // LIMIT keeps the WHERE of the reference above the join, so the reference takes no copy. The joins
        // after the first four put a second RIGHT or FULL join after t0, and a copy may also filter after
        // the first one, see testNullingJoinsBeforeLastDropNullExtendedRows(); t3 holds NULL keys.
        assertMemoryLeak(() -> {
            createTables();
            createNullKeyTable();
            final String[] predicates = {
                    "t0.c = 1", "t0.c != 1", "t0.c IS NULL", "t0.c IS NOT NULL", "t0.c IN (1, 2)", "t0.c BETWEEN 1 AND 2",
                    "t0.ts IN '2024-01-05'", "t0.ts > '2024-01-05T01:30'", "t0.s = 'a'", "t0.s != 'a'", "t0.s IN ('a', 'b')",
                    "t0.s NOT IN ('a')", "t0.s LIKE 'a%'", "t0.s ~ 'b'", "t0.c != 1 AND t0.ts < '2024-01-06'",
                    "coalesce(t0.c, 1) = 1 AND t0.ts IN '2024-01-05'", "t0.c > t0.k", "t0.c = 1 OR t0.s = 'b'", "t0.c > 0",
                    // conjuncts of several columns, false or true on the NULL row of t0
                    "t0.c - t0.k = 1", "t0.c + t0.k > 2", "t0.c != t0.k", "t0.c = t0.k", "t0.c >= t0.k",
                    "coalesce(t0.c, t0.k, 5) = 1", "coalesce(t0.c, t0.k, 1) = 1", "t0.c IS NULL OR t0.k = 1",
                    "length(t0.s) + t0.c = 2", "dateadd('d', t0.c, t0.ts) > '2024-01-06T01:30'",
                    "t0.c + t0.k BETWEEN 1 AND 3", "coalesce(t0.c, 5) + t0.k > 6", "t0.c + t0.k > 0 AND t0.s != 'a'",
                    "NOT (t0.c - t0.k = 1)"
            };
            for (String joins : new String[]{
                    X_JOINS,
                    X_FULL_JOINS,
                    Y_JOINS,
                    "FROM t0 JOIN t1 ON t1.k > t0.k RIGHT JOIN t2 ON t2.k = t1.k",
                    "FROM t0 RIGHT JOIN t1 ON t1.k = t0.k RIGHT JOIN t3 ON t3.k = t0.c",
                    "FROM t0 FULL JOIN t1 ON t1.k = t0.k RIGHT JOIN t3 ON t3.k = t0.c",
                    "FROM t0 RIGHT JOIN t1 ON t1.k = t0.k FULL JOIN t3 ON t3.k = t0.c",
                    "FROM t0 FULL JOIN t1 ON t1.k = t0.k FULL JOIN t3 ON t3.k = t0.c",
                    "FROM t0 RIGHT JOIN t1 ON t1.k = t0.k RIGHT JOIN t2 ON t2.k = t1.k FULL JOIN t3 ON t3.k = t0.c",
                    "FROM t0 RIGHT JOIN t1 ON t1.k = t0.k LEFT JOIN t3 ON t3.k = t0.c RIGHT JOIN t2 ON t2.k = t1.k",
                    "FROM t0 CROSS JOIN t2 RIGHT JOIN t1 ON t1.k = t0.k RIGHT JOIN t3 ON t3.k = t0.c",
                    "FROM t0 RIGHT JOIN t1 ON t1.k = t0.k JOIN t2 ON t2.k = t1.k RIGHT JOIN t3 ON t3.k = t0.c",
                    "FROM t0 RIGHT JOIN t1 ON t1.k > t0.k RIGHT JOIN t3 ON t3.k = t0.c",
                    "FROM t0 RIGHT JOIN t1 ON t1.k = t0.k RIGHT JOIN t3 ON t3.k > t0.c",
                    "FROM t0 RIGHT JOIN t1 ON t1.k = t0.k RIGHT JOIN t2 ON t2.k = t1.k",
                    "FROM t0 RIGHT JOIN t1 ON t1.k = t0.k RIGHT JOIN t2 ON t2.k = t1.k AND t2.k < t0.c + 5"
            }) {
                for (String predicate : predicates) {
                    assertSqlCursors(
                            "SELECT count(*) FROM (SELECT t0.c, t0.k, t0.s, t0.ts " + joins + " LIMIT 1_000_000_000) WHERE "
                                    + predicate.replace("t0.", ""),
                            "SELECT count(*) " + joins + " WHERE " + predicate
                    );
                }
            }
        });
    }

    @Test
    public void testNullExtendedRowsDroppedBeforeLaterOuterJoinForBindVariable() throws Exception {
        assertMemoryLeak(() -> {
            // the first join NULL-extends the 500 rows of m whose id is below those of l, and r holds 500 rows with a
            // NULL id, which match all of them as NULL = NULL
            execute("CREATE TABLE l (id INT, k INT)");
            execute("INSERT INTO l SELECT (1_000 + x)::INT, (x % 5)::INT FROM long_sequence(20)");
            execute("CREATE TABLE m (id INT)");
            execute("INSERT INTO m SELECT x::INT FROM long_sequence(500)");
            execute("INSERT INTO m VALUES (2_000)");
            execute("CREATE TABLE r (id INT)");
            execute("INSERT INTO r SELECT NULL::INT FROM long_sequence(500)");
            execute("INSERT INTO r VALUES (1), (1_001)");
            // k = 1 holds on l 1001, 1006, 1011 and 1016, of which r holds 1001, and k = 2 on four rows r does not hold;
            // k = NULL holds on the 500 * 500 rows joined on NULL = NULL and on r 1, which the last join NULL-extends
            final String[] joins = {"RIGHT", "FULL"};
            final int[][] expected = {{1, 0, 250_001}, {4, 4, 250_001}};
            final int[] values = {1, 2, Numbers.INT_NULL};
            for (int j = 0; j < joins.length; j++) {
                final String sql = "SELECT l.id FROM l " + joins[j] + " JOIN m ON l.id < m.id " + joins[j] + " JOIN r ON l.id = r.id WHERE l.k = $1";
                bindVariableService.clear();
                bindVariableService.setInt(0, 1);
                try (
                        RecordCursorFactory factory = select(sql);
                        SqlExecutionContextImpl context = new SqlExecutionContextImpl(engine, 1)
                ) {
                    for (int pass = 0; pass < 2; pass++) {
                        for (int v = 0; v < values.length; v++) {
                            bindVariableService.setInt(0, values[v]);
                            final CountingSqlExecutionCircuitBreaker breaker = new CountingSqlExecutionCircuitBreaker(SqlExecutionCircuitBreaker.NOOP_CIRCUIT_BREAKER);
                            context.with(sqlExecutionContext.getSecurityContext(), bindVariableService, null, -1, breaker);
                            int rows = 0;
                            try (RecordCursor cursor = factory.getCursor(context)) {
                                while (cursor.hasNext()) {
                                    rows++;
                                }
                            }
                            final String message = sql + ", $1 = " + values[v];
                            Assert.assertEquals(message, expected[j][v], rows);
                            // 20 * 501 pairs of the first join and the rows of each input, not the 250_000 pairs of NULLs
                            Assert.assertTrue(message + ": " + breaker.getCheckCount(), values[v] == Numbers.INT_NULL || breaker.getCheckCount() < 30_000);
                        }
                    }
                }
            }
        });
    }

    @Test
    public void testNullingJoinBeforeLastFilteredForBindVariable() throws Exception {
        // t0.c > $1 is false on the NULL row of t0 for every value of $1, so it filters after the RIGHT join
        // of t1 as well. For 0: (r1, 0) with t3 row 1 and (r2, 1) with t3 row 2. For 1: (r2, 1) only. For
        // NULL: no row.
        assertMemoryLeak(() -> {
            createTables();
            createNullKeyTable();
            bindVariableService.clear();
            bindVariableService.setInt(0, 0);
            final String sql = "SELECT count(*) FROM t0 RIGHT JOIN t1 ON t1.k = t0.k RIGHT JOIN t3 ON t3.k = t0.c WHERE t0.c > $1";
            assertQuery(sql)
                    .noLeakCheck()
                    .withPlanContaining("""
                            Count
                                Hash Join Light
                                  condition: t3.k=t0.c
                                    Hash Join Light
                                      condition: t1.k=t0.k
                            """)
                    .withBatchPlanContaining("Hash Join", "condition: t0.c = t3.k", "condition: t0.k = t1.k", "filter: t0.c > $1")
                    .withBatchPlanNotContaining("Hash Right Join", "└─Filter")
                    .assertsPlanNotContaining("Filter filter: $0::int<t0.c");
            assertQuery(sql)
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .assertBinds(cases(
                            BindVarTuple.ok("0", "count\n2\n", s -> s.setInt(0, 0)),
                            BindVarTuple.ok("1", "count\n1\n", s -> s.setInt(0, 1)),
                            BindVarTuple.ok("NULL", "count\n0\n", s -> s.setInt(0, Numbers.INT_NULL))
                    ));
        });
    }

    @Test
    public void testNullingJoinBeforeLastFilteredInSubQueryCteAndView() throws Exception {
        // the outer WHERE moves into the join level after its join pass, through moveWhereInsideSubQueries;
        // the rows of testNullingJoinsBeforeLastDropNullExtendedRows(): 2
        assertMemoryLeak(() -> {
            createTables();
            createNullKeyTable();
            final String joins = "FROM t0 RIGHT JOIN t1 ON t1.k = t0.k RIGHT JOIN t3 ON t3.k = t0.c";
            final String afterFirstJoin = """
                        Hash Join Light
                          condition: t3.k=t0.c
                            Hash Join Light
                              condition: t1.k=t0.k
                    """;
            assertQuery("SELECT count(*) FROM (SELECT t0.c, t3.k k3 " + joins + ") WHERE c > 0")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withPlanContaining(afterFirstJoin)
                    .withPlanNotContaining("Filter filter: 0<t0.c")
                    .withBatchPlanContaining("condition: t0.c = t3.k", "condition: t0.k = t1.k", "filter: t0.c > 0")
                    .withBatchPlanNotContaining("Hash Right Join", "└─Filter")
                    .returns("count\n2\n");
            assertQuery("WITH j AS (SELECT t0.c, t3.k k3 " + joins + ") SELECT count(*) FROM j WHERE c > 0")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withPlanContaining(afterFirstJoin)
                    .withPlanNotContaining("Filter filter: 0<t0.c")
                    .withBatchPlanContaining("condition: t0.c = t3.k", "condition: t0.k = t1.k", "filter: t0.c > 0")
                    .withBatchPlanNotContaining("Hash Right Join", "└─Filter")
                    .returns("count\n2\n");
            execute("CREATE VIEW v AS (SELECT t0.c, t3.k k3 " + joins + ")");
            assertQuery("SELECT count(*) FROM v WHERE c > 0")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withPlanContaining(afterFirstJoin)
                    .withPlanNotContaining("Filter filter: 0<t0.c")
                    .withBatchPlanContaining("condition: t0.c = t3.k", "condition: t0.k = t1.k", "filter: t0.c > 0")
                    .withBatchPlanNotContaining("Hash Right Join", "└─Filter")
                    .returns("count\n2\n");
        });
    }

    @Test
    public void testNullingJoinBeforeLastFilteredOnce() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            createNullKeyTable();
            // t0.c > 0 and t2.k > 0 filter the scans of t0 and t2 alone, as every outer join is reduced and
            // runs as its INNER JOIN spelling does: r1 and r2, each with t2 rows 1, 2 and 9
            assertQuery("SELECT count(*) FROM t0 CROSS JOIN t2 RIGHT JOIN t1 ON t1.k = t0.k RIGHT JOIN t3 ON t3.k = t0.c"
                    + " WHERE t0.c > 0 AND t2.k > 0")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withPlanOf("SELECT count(*) FROM t0 CROSS JOIN t2 JOIN t1 ON t1.k = t0.k JOIN t3 ON t3.k = t0.c"
                            + " WHERE t0.c > 0 AND t2.k > 0")
                    .withPlanContaining("filter: 0<c\n", "filter: 0<k\n")
                    .withPlanNotContaining("Filter filter: 0<t0.c")
                    .withBatchPlanOf("SELECT count(*) FROM t0 CROSS JOIN t2 JOIN t1 ON t1.k = t0.k JOIN t3 ON t3.k = t0.c"
                            + " WHERE t0.c > 0 AND t2.k > 0")
                    .withBatchPlanContaining("filter: t0.c > 0", "filter: t2.k > 0")
                    .withBatchPlanNotContaining("Hash Right Join")
                    .returns("count\n6\n");
            assertQuery("SELECT count(*) FROM t0 RIGHT JOIN t1 ON t1.k = t0.k RIGHT JOIN t3 ON t3.k = t0.c"
                    + " WHERE t0.c != 2 AND t0.ts IN '2024-01-05' AND t0.c > 0")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withPlanContaining(
                            """
                                        Hash Join Light
                                          condition: t3.k=t0.c
                                            Hash Join Light
                                              condition: t1.k=t0.k
                                    """,
                            "filter: (c!=2 and 0<c)\n",
                            "Interval forward scan on: t0"
                    )
                    .withPlanNotContaining("Filter filter: t0.ts", "Hash Right Outer Join")
                    .withBatchPlanContaining("Interval Scan | t0", "filter: t0.c != 2 AND t0.c > 0")
                    .withBatchPlanNotContaining("Hash Right Join", "└─Filter")
                    .returns("count\n1\n");
        });
    }

    @Test
    public void testNullingJoinBeforeLastFilteredWithLatestOn() throws Exception {
        // LATEST ON picks a -> (c 2) and b -> (c 1), and c = 1 keeps b, matched with t1 rows 0 and 1, which
        // t2 rows 0 and 1 match; t3 row 1 matches both rows. c = 1 drops the rows that both RIGHT joins
        // NULL-extend on the side of t0, so they run as INNER joins, and t3.k = t0.c carries it to t3
        assertMemoryLeak(() -> {
            createLatestOnTables();
            createNullKeyTable();
            assertQuery("SELECT count(*) FROM t0 CROSS JOIN t1 RIGHT JOIN t2 ON t2.k = t1.k RIGHT JOIN t3 ON t3.k = t0.c"
                    + " WHERE t0.c = 1 LATEST ON ts PARTITION BY k")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withPlanContaining("filter: k=1\n")
                    .withPlanNotContaining("Filter filter: t0.c=1", "Outer Join")
                    .withBatchPlanContaining("Latest By", "filter: t0.c = 1", "filter: t3.k = 1")
                    .withBatchPlanNotContaining("Hash Right Join")
                    .returns("count\n2\n");
            assertFilteredAfterLatestOn("SELECT count(*) FROM t0 CROSS JOIN t1 RIGHT JOIN t2 ON t2.k = t1.k RIGHT JOIN t3 ON t3.k = t0.c"
                    + " WHERE t0.c = 1 LATEST ON ts PARTITION BY k");
        });
    }

    @Test
    public void testNullingJoinBeforeLastNotFiltered() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            createNullKeyTable();
            // the RIGHT join of t2 matches on t1 and t2 alone, so it matches the NULL row of t1 row 5 as it
            // would match the t0 rows that the copy on the t0 scan drops, and the copy filters no more:
            // t2 rows 0 and 1 match (r1, 0) and (r2, 1)
            assertQuery("SELECT count(*) FROM t0 RIGHT JOIN t1 ON t1.k = t0.k RIGHT JOIN t2 ON t2.k = t1.k WHERE t0.c > 0")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withPlan("""
                            Count
                                Hash Join Light
                                  condition: t2.k=t1.k
                                    Hash Join Light
                                      condition: t1.k=t0.k
                                        Async JIT Filter workers: 1
                                          filter: 0<c
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: t0
                                        Hash
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: t1
                                    Hash
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: t2
                            """)
                    .withBatchPlan("""
                            ---------------------------------------------
                            | Id | Operation          | Table | Workers |
                            ---------------------------------------------
                            |  0 | Group By           |       |       1 |
                            |* 1 | └─Hash Join        |       |       1 |
                            |* 2 |   ├─Hash Join      |       |       1 |
                            |* 3 |   │ ├─Table Scan   | t0    |       1 |
                            |  4 |   │ └─Hash Build   |       |       1 |
                            |  5 |   │   └─Table Scan | t1    |       1 |
                            |  6 |   └─Hash Build     |       |       1 |
                            |  7 |     └─Table Scan   | t2    |       1 |
                            ---------------------------------------------
                            
                              0 - values: [count()]
                              1 - condition: t1.k = t2.k
                              2 - condition: t0.k = t1.k
                              3 - filter: t0.c > 0
                            
                            Note
                              - operation 6 counts matches per key
                            """)
                    .returns("count\n2\n");
            // the condition of the RIGHT join of t2 beside its key reads t2 alone: the same rows
            assertQuery("SELECT count(*) FROM t0 RIGHT JOIN t1 ON t1.k = t0.k RIGHT JOIN t2 ON t2.k = t1.k AND t2.k < 5 WHERE t0.c > 0")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withPlanContaining(
                            """
                                        Hash Join Light
                                          condition: t2.k=t1.k
                                            Hash Join Light
                                              condition: t1.k=t0.k
                                    """,
                            "filter: k<5\n"
                    )
                    .withPlanNotContaining("Filter filter: 0<t0.c", "Filter filter: t2.k<5")
                    .withBatchPlanContaining("condition: t1.k = t2.k", "condition: t0.k = t1.k", "filter: t0.c > 0", "filter: t2.k < 5")
                    .withBatchPlanNotContaining("Hash Right Join", "└─Filter")
                    .returns("count\n2\n");
            // neither a CROSS join between the RIGHT joins nor the last join, keyed on the CROSS join, matches
            // on t0: (r1, 0), (r2, 1) and the NULL row of t1 row 5 with each t2 row, of which t3 rows 1 and 2
            // match t2 rows 1 and 2
            assertQuery("SELECT count(*) FROM t0 RIGHT JOIN t1 ON t1.k = t0.k CROSS JOIN t2 RIGHT JOIN t3 ON t3.k = t2.k WHERE t0.c > 0")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withPlan("""
                            Count
                                Hash Join Light
                                  condition: t3.k=t2.k
                                    Cross Join
                                        Hash Join Light
                                          condition: t1.k=t0.k
                                            Async JIT Filter workers: 1
                                              filter: 0<c
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: t0
                                            Hash
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: t1
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: t2
                                    Hash
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: t3
                            """)
                    .withBatchPlan("""
                            ------------------------------------------------
                            |  Id | Operation            | Table | Workers |
                            ------------------------------------------------
                            |   0 | Group By             |       |       1 |
                            |*  1 | └─Hash Join          |       |       1 |
                            |   2 |   ├─Cross Join       |       |       1 |
                            |*  3 |   │ ├─Hash Join      |       |       1 |
                            |*  4 |   │ │ ├─Table Scan   | t0    |       1 |
                            |   5 |   │ │ └─Hash Build   |       |       1 |
                            |   6 |   │ │   └─Table Scan | t1    |       1 |
                            |   7 |   │ └─Build          |       |       1 |
                            |   8 |   │   └─Table Scan   | t2    |       1 |
                            |   9 |   └─Hash Build       |       |       1 |
                            |  10 |     └─Table Scan     | t3    |       1 |
                            ------------------------------------------------
                            
                               0 - values: [count()]
                               1 - condition: t2.k = t3.k
                               3 - condition: t0.k = t1.k
                               4 - filter: t0.c > 0
                            
                            Note
                              - operation 9 counts matches per key
                            """)
                    .returns("count\n4\n");
            // t2 joins after the RIGHT join of t1, so only the last RIGHT join NULL-extends it, and its copy
            // filters only its scan: (r2, 1) with t2 row 1 and t3 row 2
            assertQuery("SELECT count(*) FROM t0 RIGHT JOIN t1 ON t1.k = t0.k JOIN t2 ON t2.k = t1.k RIGHT JOIN t3 ON t3.k = t0.c"
                    + " WHERE t2.k > 0")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withPlan("""
                            Count
                                Hash Join Light
                                  condition: t3.k=t0.c
                                    Hash Join Light
                                      condition: t2.k=t1.k
                                        Hash Right Outer Join Light
                                          condition: t1.k=t0.k
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: t0
                                            Hash
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: t1
                                        Hash
                                            Async JIT Filter workers: 1
                                              filter: 0<k
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: t2
                                    Hash
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: t3
                            """)
                    .withBatchPlan("""
                            -------------------------------------------------
                            |  Id | Operation             | Table | Workers |
                            -------------------------------------------------
                            |   0 | Group By              |       |       1 |
                            |*  1 | └─Hash Join           |       |       1 |
                            |*  2 |   ├─Hash Join         |       |       1 |
                            |*  3 |   │ ├─Hash Right Join |       |       1 |
                            |   4 |   │ │ ├─Table Scan    | t0    |       1 |
                            |   5 |   │ │ └─Hash Build    |       |       1 |
                            |   6 |   │ │   └─Table Scan  | t1    |       1 |
                            |   7 |   │ └─Hash Build      |       |       1 |
                            |*  8 |   │   └─Table Scan    | t2    |       1 |
                            |   9 |   └─Hash Build        |       |       1 |
                            |  10 |     └─Table Scan      | t3    |       1 |
                            -------------------------------------------------
                            
                               0 - values: [count()]
                               1 - condition: t0.c = t3.k
                               2 - condition: t1.k = t2.k
                               3 - condition: t0.k = t1.k
                               8 - filter: t2.k > 0
                            
                            Note
                              - operation 9 counts matches per key
                            """)
                    .returns("count\n1\n");
            // c != 1 holds for NULL, so it gets no copy: (r2, 1) with t3 row 2, and the NULL row of t1 row 5
            // with both NULL keys of t3
            assertQuery("SELECT count(*) FROM t0 RIGHT JOIN t1 ON t1.k = t0.k RIGHT JOIN t3 ON t3.k = t0.c WHERE t0.c != 1")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withPlan("""
                            Count
                                Filter filter: t0.c!=1
                                    Hash Right Outer Join Light
                                      condition: t3.k=t0.c
                                        Hash Right Outer Join Light
                                          condition: t1.k=t0.k
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: t0
                                            Hash
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: t1
                                        Hash
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: t3
                            """)
                    .withBatchPlan("""
                            ------------------------------------------------
                            | Id | Operation             | Table | Workers |
                            ------------------------------------------------
                            |  0 | Group By              |       |       1 |
                            |* 1 | └─Filter              |       |       1 |
                            |* 2 |   └─Hash Right Join   |       |       1 |
                            |* 3 |     ├─Hash Right Join |       |       1 |
                            |  4 |     │ ├─Table Scan    | t0    |       1 |
                            |  5 |     │ └─Hash Build    |       |       1 |
                            |  6 |     │   └─Table Scan  | t1    |       1 |
                            |  7 |     └─Hash Build      |       |       1 |
                            |  8 |       └─Table Scan    | t3    |       1 |
                            ------------------------------------------------
                            
                              0 - values: [count()]
                              1 - filter: t0.c != 1
                              2 - condition: t0.c = t3.k
                              3 - condition: t0.k = t1.k
                            """)
                    .returns("count\n3\n");
        });
    }

    @Test
    public void testNullingJoinsBeforeLastDropNullExtendedRows() throws Exception {
        // A second RIGHT or FULL join follows t0, keyed on t0.c. The copy of c > 0 on the t0 scan drops
        // r3, so the RIGHT join of t1 NULL-extends t0 in every t1 row that matched only rejected rows, and
        // the next join would match each such row with both NULL keys of t3. A copy of c > 0 drops these
        // rows right after each RIGHT or FULL join but the last, which filters by c > 0 itself, when a
        // later join matches on t0. t0 RIGHT JOIN t1 holds (r1, 0) and (r2, 1), which t3 rows 1 and 2 match:
        // 2 rows.
        assertMemoryLeak(() -> {
            createTables();
            createNullKeyTable();
            assertQuery("SELECT count(*) FROM t0 RIGHT JOIN t1 ON t1.k = t0.k RIGHT JOIN t3 ON t3.k = t0.c WHERE t0.c > 0")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withPlan("""
                            Count
                                Hash Join Light
                                  condition: t3.k=t0.c
                                    Hash Join Light
                                      condition: t1.k=t0.k
                                        Async JIT Filter workers: 1
                                          filter: 0<c
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: t0
                                        Hash
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: t1
                                    Hash
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: t3
                            """)
                    .withBatchPlan("""
                            ---------------------------------------------
                            | Id | Operation          | Table | Workers |
                            ---------------------------------------------
                            |  0 | Group By           |       |       1 |
                            |* 1 | └─Hash Join        |       |       1 |
                            |* 2 |   ├─Hash Join      |       |       1 |
                            |* 3 |   │ ├─Table Scan   | t0    |       1 |
                            |  4 |   │ └─Hash Build   |       |       1 |
                            |  5 |   │   └─Table Scan | t1    |       1 |
                            |  6 |   └─Hash Build     |       |       1 |
                            |* 7 |     └─Table Scan   | t3    |       1 |
                            ---------------------------------------------
                            
                              0 - values: [count()]
                              1 - condition: t0.c = t3.k
                              2 - condition: t0.k = t1.k
                              3 - filter: t0.c > 0
                              7 - filter: t3.k > 0
                            
                            Note
                              - operation 6 counts matches per key
                            """)
                    .returns("count\n2\n");
            // the FULL join of t1 also keeps r4, which matches no t1 row, and t3 row 1 matches it: 3 rows
            assertQuery("SELECT count(*) FROM t0 FULL JOIN t1 ON t1.k = t0.k RIGHT JOIN t3 ON t3.k = t0.c WHERE t0.c > 0")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withPlanContaining("""
                                Hash Join Light
                                  condition: t3.k=t0.c
                                    Hash Left Outer Join Light
                                      condition: t1.k=t0.k
                            """)
                    .withPlanNotContaining("Filter filter: 0<t0.c")
                    .withBatchPlanContaining("Hash Join", "Hash Left Join", "condition: t0.c = t3.k", "condition: t0.k = t1.k", "filter: t0.c > 0")
                    .withBatchPlanNotContaining("Hash Full Join", "Hash Right Join", "└─Filter")
                    .returns("count\n3\n");
            // the last join is a FULL join, which keeps no t0 row that the RIGHT join of t1 dropped: 2 rows
            assertQuery("SELECT count(*) FROM t0 RIGHT JOIN t1 ON t1.k = t0.k FULL JOIN t3 ON t3.k = t0.c WHERE t0.c > 0")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withPlanContaining("""
                                Hash Left Outer Join Light
                                  condition: t3.k=t0.c
                                    Hash Join Light
                                      condition: t1.k=t0.k
                            """)
                    .withPlanNotContaining("Filter filter: 0<t0.c")
                    .withBatchPlanContaining("Hash Left Join", "Hash Join", "condition: t0.c = t3.k", "condition: t0.k = t1.k", "filter: t0.c > 0")
                    .withBatchPlanNotContaining("Hash Full Join", "Hash Right Join", "└─Filter")
                    .returns("count\n2\n");
            // all three RIGHT joins downgrade to INNER, eliminating every duplicate post-join filter
            assertQuery("SELECT count(*) FROM t0 RIGHT JOIN t1 ON t1.k = t0.k RIGHT JOIN t2 ON t2.k = t1.k"
                    + " RIGHT JOIN t3 ON t3.k = t0.c WHERE t0.c > 0")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withPlan("""
                            Count
                                Hash Join Light
                                  condition: t3.k=t0.c
                                    Hash Join Light
                                      condition: t2.k=t1.k
                                        Hash Join Light
                                          condition: t1.k=t0.k
                                            Async JIT Filter workers: 1
                                              filter: 0<c
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: t0
                                            Hash
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: t1
                                        Hash
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: t2
                                    Hash
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: t3
                            """)
                    .withBatchPlan("""
                            ------------------------------------------------
                            |  Id | Operation            | Table | Workers |
                            ------------------------------------------------
                            |   0 | Group By             |       |       1 |
                            |*  1 | └─Hash Join          |       |       1 |
                            |*  2 |   ├─Hash Join        |       |       1 |
                            |*  3 |   │ ├─Hash Join      |       |       1 |
                            |*  4 |   │ │ ├─Table Scan   | t0    |       1 |
                            |   5 |   │ │ └─Hash Build   |       |       1 |
                            |   6 |   │ │   └─Table Scan | t1    |       1 |
                            |   7 |   │ └─Hash Build     |       |       1 |
                            |   8 |   │   └─Table Scan   | t2    |       1 |
                            |   9 |   └─Hash Build       |       |       1 |
                            |* 10 |     └─Table Scan     | t3    |       1 |
                            ------------------------------------------------
                            
                               0 - values: [count()]
                               1 - condition: t0.c = t3.k
                               2 - condition: t1.k = t2.k
                               3 - condition: t0.k = t1.k
                               4 - filter: t0.c > 0
                              10 - filter: t3.k > 0
                            
                            Note
                              - operation 9 counts matches per key
                            """)
                    .returns("count\n2\n");
            // a LEFT join keyed on t0.c NULL-extends no t0 row, so no copy filters after it; t2 rows 0 and 1
            // match (r1, 0, 1) and (r2, 1, 2)
            assertQuery("SELECT count(*) FROM t0 RIGHT JOIN t1 ON t1.k = t0.k LEFT JOIN t3 ON t3.k = t0.c"
                    + " RIGHT JOIN t2 ON t2.k = t1.k WHERE t0.c > 0")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withPlanContaining("""
                                Hash Join Light
                                  condition: t2.k=t1.k
                                    Hash Left Outer Join Light
                                      condition: t3.k=t0.c
                                        Hash Join Light
                                          condition: t1.k=t0.k
                            """)
                    .withPlanNotContaining("Filter filter: 0<t0.c")
                    .withBatchPlanContaining("Hash Join", "Hash Left Join", "condition: t1.k = t2.k", "condition: t0.c = t3.k", "condition: t0.k = t1.k", "filter: t0.c > 0")
                    .withBatchPlanNotContaining("Hash Right Join", "└─Filter")
                    .returns("count\n2\n");
            // a non-equi RIGHT join of t1 runs as an INNER join does: t1 row 1 matches r1 and t1 row 5 matches
            // r1, r2 and r4, and t3 rows 1 and 2 match all four rows
            assertQuery("SELECT count(*) FROM t0 RIGHT JOIN t1 ON t1.k > t0.k RIGHT JOIN t3 ON t3.k = t0.c WHERE t0.c > 0")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withPlanOf("SELECT count(*) FROM t0 JOIN t1 ON t1.k > t0.k JOIN t3 ON t3.k = t0.c WHERE t0.c > 0")
                    .withPlanContaining("filter: 0<c\n")
                    .withBatchPlanOf("SELECT count(*) FROM t0 JOIN t1 ON t1.k > t0.k JOIN t3 ON t3.k = t0.c WHERE t0.c > 0")
                    .withBatchPlanContaining("filter: t0.c > 0")
                    .returns("count\n4\n");
            // the condition of the last join beside its key reads t0, which the RIGHT join of t1 NULL-extends:
            // t2 rows 0 and 1 match (r1, 0) and (r2, 1)
            assertQuery("SELECT count(*) FROM t0 RIGHT JOIN t1 ON t1.k = t0.k RIGHT JOIN t2 ON t2.k = t1.k AND t2.k < t0.c + 5"
                    + " WHERE t0.c > 0")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withPlanContaining("""
                                Filter filter: t2.k<t0.c+5
                                    Hash Join Light
                                      condition: t2.k=t1.k
                                        Hash Join Light
                                          condition: t1.k=t0.k
                            """)
                    .withPlanNotContaining("Filter filter: 0<t0.c")
                    .withBatchPlanContaining("filter: t2.k < t0.c + 5", "condition: t1.k = t2.k", "condition: t0.k = t1.k", "filter: t0.c > 0")
                    .withBatchPlanNotContaining("Hash Right Join")
                    .returns("count\n2\n");
            // a non-equi last join runs as an INNER join does too: t3 row 2 matches (r1, 0)
            assertQuery("SELECT count(*) FROM t0 RIGHT JOIN t1 ON t1.k = t0.k RIGHT JOIN t3 ON t3.k > t0.c WHERE t0.c > 0")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withPlanContaining("""
                                Filter filter: t0.c<t3.k
                                    Cross Join
                                        Hash Join Light
                                          condition: t1.k=t0.k
                            """)
                    .withBatchPlanContaining("Cross Join", "Hash Join", "filter: t3.k > t0.c", "condition: t0.k = t1.k", "filter: t0.c > 0")
                    .withBatchPlanNotContaining("Hash Right Join")
                    .returns("count\n1\n");
            // a CROSS join between the RIGHT joins has no condition, and the last join matches on t0: (r1, 0)
            // and (r2, 1) with each t2 row, matched by t3 rows 1 and 2
            assertQuery("SELECT count(*) FROM t0 RIGHT JOIN t1 ON t1.k = t0.k CROSS JOIN t2 RIGHT JOIN t3 ON t3.k = t0.c WHERE t0.c > 0")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withPlanContaining("""
                                Cross Join
                                    Hash Join Light
                                      condition: t3.k=t0.c
                                        Hash Join Light
                                          condition: t1.k=t0.k
                            """)
                    .withPlanNotContaining("Filter filter: 0<t0.c")
                    .withBatchPlanContaining("Cross Join", "Hash Join", "condition: t0.c = t3.k", "condition: t0.k = t1.k", "filter: t0.c > 0")
                    .withBatchPlanNotContaining("Hash Right Join", "└─Filter")
                    .returns("count\n8\n");
        });
    }

    @Test
    public void testNowStableAndRandomUnstable() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            // now() is stable within an execution: 2024-01-06T00:30 minus a day keeps r1, r2 and r3
            setCurrentMicros(1_704_501_000_000_000L);
            assertScanFilteredCount("SELECT count(*) " + Y_JOINS + " WHERE t0.ts > dateadd('d', -1, now())", 9, true);
            // rnd_int() and systimestamp() change per call, so they get no copy, on either side of the comparison
            // or as a bound of BETWEEN: a conjunct of the WHERE clause of the join drops the rows that the RIGHT
            // JOIN NULL-extends, so the join runs as its INNER JOIN spelling does, which evaluates it once, and a
            // filter over the join leaves the scan unfiltered
            assertQuery("SELECT count(*) " + Y_JOINS + " WHERE t0.c > rnd_int(0, 2, 0)")
                    .noLeakCheck()
                    .withBatchPlanMatching("(?s)\\|\\s+\\d+ \\|[^\\n]*Table Scan\\s*\\| t0\\s*\\|")
                    .withBatchPlanContaining("filter: t0.c > rnd_int(0, 2, 0)")
                    .assertsPlanNotContaining("filter: c>rnd_int");
            assertRunsOnceAsInnerJoin(" WHERE t0.c > rnd_int(0, 2, 0)", "rnd_int(");
            assertRunsOnceAsInnerJoin(" WHERE t0.ts > systimestamp()", "systimestamp()");
            assertRunsOnceAsInnerJoin(" WHERE rnd_int(0, 2, 0) < t0.c", "rnd_int(");
            assertRunsOnceAsInnerJoin(" WHERE t0.c BETWEEN rnd_int(0, 1, 0) AND 2", "rnd_int(");
            assertScanFiltered("SELECT count(*) FROM (SELECT t0.c, t0.ts " + X_JOINS + ") WHERE c > rnd_int(0, 2, 0)", false);
            // an unstable conjunct gets no copy even when another conjunct rejects NULL
            assertScanFiltered("SELECT count(*) " + Y_JOINS + " WHERE t0.c = 1 AND t0.k < rnd_int(0, 2, 0)", true);
        });
    }

    @Test
    public void testNullRejectionAsOfJoinWhere() throws Exception {
        assertMemoryLeak(() -> {
            createBaseTables();
            assertQuery("SELECT a.id, b.k FROM a ASOF JOIN b ON a.id = b.id WHERE b.k = 10 AND b.k = 10")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            id\tk
                            1\t10
                            """);

            bindVariableService.clear();
            bindVariableService.setInt(0, 10);
            assertQuery("SELECT a.id, b.k FROM a ASOF JOIN b ON a.id = b.id WHERE b.k = 10 + 0")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            id\tk
                            1\t10
                            """);
            assertQuery("SELECT a.id, b.k FROM a ASOF JOIN b ON a.id = b.id WHERE b.k = $1 AND (b.k + 1) > $1")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            id\tk
                            1\t10
                            """);
            assertQuery("SELECT a.id, b.k FROM a ASOF JOIN b ON a.id = b.id WHERE b.k = length('1234567890')")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            id\tk
                            1\t10
                            """);
        });
    }

    @Test
    public void testNullRejectionBindVariablesAndRuntimeConstants() throws Exception {
        assertMemoryLeak(() -> {
            createBaseTables();
            final String nonRejectBindSql = "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.id WHERE coalesce(a.x, 1000) > $1";
            bindVariableService.clear();
            bindVariableService.setInt(0, 5);
            // true on the NULL row of a when $1 < 1000: the RIGHT JOIN stays, and reads a filtered unless that holds
            assertQuery(nonRejectBindSql)
                    .noLeakCheck()
                    .withBatchPlanContaining("Hash Right Join", "Conditional Filter", "guard: 1000 > $1")
                    .assertsPlanContaining("Hash Right Outer Join", "Conditional Filter guard: $0::int<1000");
            assertBindQuery(
                    nonRejectBindSql,
                    BindVarTuple.ok("int 5", "id\tk\n1\t10\nnull\t20\n", s -> s.setInt(0, 5)),
                    BindVarTuple.ok("int 2000", "id\tk\n", s -> s.setInt(0, 2000))
            );

            // false on the NULL row of a for any $1 and $2, so these run as their INNER JOIN spelling
            final String rejectBindSql = "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.id WHERE (a.x + 1) > $1";
            bindVariableService.clear();
            bindVariableService.setInt(0, 5);
            assertQuery(rejectBindSql).noLeakCheck()
                    .withBatchPlanOf(rejectBindSql.replace("RIGHT JOIN", "JOIN"))
                    .assertsPlanOf(rejectBindSql.replace("RIGHT JOIN", "JOIN"));
            assertBindQuery(
                    rejectBindSql,
                    BindVarTuple.ok("int 5", "id\tk\n1\t10\n", s -> s.setInt(0, 5)),
                    BindVarTuple.ok("int null", "id\tk\n", s -> s.setInt(0, Numbers.INT_NULL)),
                    BindVarTuple.ok("int min+1", "id\tk\n1\t10\n", s -> s.setInt(0, Integer.MIN_VALUE + 1))
            );

            final String rejectBetweenBindSql = "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.id WHERE (a.x + 1) BETWEEN $1 AND $2";
            bindVariableService.clear();
            bindVariableService.setInt(0, 1);
            bindVariableService.setInt(1, 20);
            assertQuery(rejectBetweenBindSql)
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanOf(rejectBetweenBindSql.replace("RIGHT JOIN", "JOIN"))
                    .withBatchPlanOf(rejectBetweenBindSql.replace("RIGHT JOIN", "JOIN"))
                    .returns("""
                            id\tk
                            1\t10
                            """);

            final String nonEffConstSql = "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.id WHERE (a.x + 1) > length('abc')";
            assertQuery(nonEffConstSql)
                    .noLeakCheck()
                    .withBatchPlanContaining("filter: a.x + 1 > 3")
                    .assertsPlanContaining("filter: 3<x+1");
            assertQuery(nonEffConstSql)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            id\tk
                            1\t10
                            """);

            final String runtimeConstSql = "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.id WHERE dateadd('s', 1, a.ts) < now()";
            // now() folds into the interval of the scan at compile time, so the plans of two compilations differ
            assertQuery(runtimeConstSql)
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanContaining("Hash Join Light")
                    .withPlanNotContaining("Outer")
                    .withBatchPlanContaining("Hash Join", "Interval Scan | a")
                    .withBatchPlanNotContaining("Hash Right Join")
                    .returns("""
                            id\tk
                            1\t10
                            """);

            final String compoundBindSql = "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.id WHERE a.x = (0 * $1)";
            bindVariableService.clear();
            bindVariableService.setInt(0, 7);
            assertQuery(compoundBindSql)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            id\tk
                            """);

            final String bindThenConstOr = "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.id"
                    + " WHERE a.x = $1 OR a.y = (1 + 19)";
            bindVariableService.clear();
            bindVariableService.setInt(0, 999);
            assertQuery(bindThenConstOr)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            id\tk
                            1\t10
                            """);

            final String transitiveBindKeySql = "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.id WHERE a.id = $1";
            bindVariableService.clear();
            bindVariableService.setInt(0, 1);
            assertQuery(transitiveBindKeySql)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            id\tk
                            1\t10
                            """);

            final String bareColCompoundConstSql = "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.id WHERE a.x > (1 + 8)";
            assertQuery(bareColCompoundConstSql)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            id\tk
                            1\t10
                            """);

            final String constFuncSql = "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.id WHERE a.x + 1 = abs(11)";
            assertQuery(constFuncSql)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            id\tk
                            1\t10
                            """);

            final String innerOnBindTransitiveSql = "SELECT a.id, d.k, b.k, c.k FROM a"
                    + " INNER JOIN b d ON d.id = a.id"
                    + " RIGHT JOIN b ON a.id = b.id"
                    + " INNER JOIN b c ON c.id = a.id AND a.id = $1";
            bindVariableService.clear();
            bindVariableService.setInt(0, 1);
            assertQuery(innerOnBindTransitiveSql)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            id\tk\tk1\tk2
                            1\t10\t10\t10
                            """);
        });
    }

    @Test
    public void testNullRejectionCheapAndExpensiveRejectorsAfterRightJoins() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE a (id INT, x INT, y INT, s VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE b (id INT, k INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE c (id INT, k INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE d (id INT, k INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO a VALUES
                    (1, 10, 20, 'alpha', '2024-01-01T00:00:00.000000Z'),
                    (2, null, 20, 'beta', '2024-01-01T01:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO b VALUES
                    (1, 10, '2024-01-01T00:00:00.000000Z'),
                    (3, 30, '2024-01-01T01:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO c VALUES
                    (1, 10, '2024-01-01T00:00:00.000000Z'),
                    (3, 30, '2024-01-01T01:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO d VALUES
                    (1, 10, '2024-01-01T00:00:00.000000Z'),
                    (3, 30, '2024-01-01T01:00:00.000000Z')
                    """);

            final String expThenCheapSql = "SELECT a.id, b.k, d.k, c.k FROM a RIGHT JOIN b ON a.id > 0"
                    + " RIGHT JOIN d ON d.id = a.id INNER JOIN c ON c.id = a.id AND c.id = b.id"
                    + " WHERE md5(a.s) IS NOT NULL AND a.x = 10";
            assertQuery(expThenCheapSql)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            id\tk\tk1\tk2
                            1\t10\t10\t10
                            """);

            // c.id = a.id drops every row the RIGHT JOIN NULL-extends, so the join runs as its INNER JOIN spelling
            final String reducedUnstableSql = "SELECT a.id, b.k, c.k FROM a RIGHT JOIN b ON a.id > 0"
                    + " INNER JOIN c ON c.id = a.id AND c.id = b.id WHERE a.x > rnd_int(0, 10, 0)";
            assertQuery(reducedUnstableSql).noLeakCheck()
                    .withBatchPlanOf(reducedUnstableSql.replace("RIGHT JOIN", "JOIN"))
                    .assertsPlanOf(reducedUnstableSql.replace("RIGHT JOIN", "JOIN"));

            // a.id IS NULL keeps the rows the RIGHT JOIN NULL-extends, and the unstable filter stays above it
            final String cachedUnstableSql = "SELECT a.id, b.k, c.k FROM a RIGHT JOIN b ON a.id > 0"
                    + " INNER JOIN c ON c.id = b.id WHERE a.x > rnd_int(0, 10, 0) OR a.id IS NULL";
            final String unstablePlan = planOf(cachedUnstableSql);
            if (isBatchEngine()) {
                // BATCH flips keyless RIGHT JOIN to Nested Loop Left Join probing b; verify the unstable Filter sits above it.
                final int filterPos = unstablePlan.indexOf("Filter");
                final int joinPos = unstablePlan.indexOf("Nested Loop Left Join");
                Assert.assertTrue(unstablePlan, filterPos > 0 && joinPos > filterPos);
                Assert.assertFalse(unstablePlan, plansBelowJoins(cachedUnstableSql).contains("rnd_int"));
            } else {
                final int rightJoinPos = unstablePlan.indexOf("Nested Loop Right Join");
                Assert.assertTrue(unstablePlan, rightJoinPos > 0);
                Assert.assertFalse(unstablePlan, unstablePlan.substring(rightJoinPos).contains("rnd_int"));
            }

            final String innerOnSql = "SELECT a.id, b.k, c.k FROM a RIGHT JOIN b ON a.id > 0"
                    + " INNER JOIN c ON c.id = a.id AND c.id = b.id AND a.x = 10";
            assertQuery(innerOnSql)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            id\tk\tk1
                            1\t10\t10
                            """);

            final String multiTableGtSql = "SELECT a.id, b.k, c.k FROM a RIGHT JOIN b ON a.id > 0"
                    + " INNER JOIN c ON c.id = a.id AND c.id = b.id WHERE b.k > c.k - 1 AND a.x > b.k - 1";
            assertQuery(multiTableGtSql)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            id\tk\tk1
                            1\t10\t10
                            """);

            final String transitiveKeySql = "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.id WHERE a.id = 1";
            assertQuery(transitiveKeySql)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            id\tk
                            1\t10
                            """);
        });
    }

    @Test
    public void testNullRejectionDeepPredicates() throws Exception {
        assertMemoryLeak(() -> {
            createBaseTables();
            final int deep = 12_000;

            final StringBuilder deepBindSql = new StringBuilder(
                    "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.id WHERE a.s ~ '[' AND "
            );
            for (int i = 0; i < deep; i++) {
                deepBindSql.append("coalesce(a.x, ");
            }
            deepBindSql.append("$1");
            for (int i = 0; i < deep; i++) {
                deepBindSql.append(')');
            }
            deepBindSql.append(" = 1");

            final StringBuilder deepRenameSql = new StringBuilder(
                    "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.id WHERE "
            );
            for (int i = 0; i < deep; i++) {
                deepRenameSql.append("coalesce(a.x, ");
            }
            deepRenameSql.append("no_such_probe_func(a.x)");
            for (int i = 0; i < deep; i++) {
                deepRenameSql.append(')');
            }
            deepRenameSql.append(" = 1");

            final StringBuilder deepSubquerySql = new StringBuilder(
                    "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.id WHERE a.s ~ '[' AND "
            );
            for (int i = 0; i < deep; i++) {
                deepSubquerySql.append("coalesce(a.x, ");
            }
            deepSubquerySql.append("(SELECT 1)");
            for (int i = 0; i < deep; i++) {
                deepSubquerySql.append(')');
            }
            deepSubquerySql.append(" = 1");

            bindVariableService.clear();
            bindVariableService.setInt(0, 10);
            assertCompileFailsContaining(deepBindSql, "expression is too deeply nested [max=1000]");
            assertCompileFailsContaining(deepRenameSql, "expression is too deeply nested [max=1000]");
            assertCompileFailsContaining(deepSubquerySql, "expression is too deeply nested [max=1000]");

            setProperty(PropertyKey.CAIRO_SQL_EXPRESSION_MAX_DEPTH, 2_000);

            final int endToEndDepth = 1_500;
            final StringBuilder multiArgSql = new StringBuilder(
                    "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.id WHERE "
            );
            for (int i = 0; i < endToEndDepth; i++) {
                multiArgSql.append("coalesce(a.x, ");
            }
            multiArgSql.append("coalesce(a.x, a.x, 1 + 2)");
            for (int i = 0; i < endToEndDepth; i++) {
                multiArgSql.append(')');
            }
            multiArgSql.append(" = 10");
            assertQuery(multiArgSql)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            id\tk
                            1\t10
                            """);
        });
    }

    @Test
    public void testNullRejectionInLateralBody() throws Exception {
        assertMemoryLeak(() -> {
            createBaseTables();
            final String nonRejectLateral = "SELECT a.id, l.k FROM a CROSS JOIN LATERAL ("
                    + "SELECT r.k FROM b JOIN b b2 ON b2.id = b.id AND b2.id = a.id"
                    + " RIGHT JOIN b r ON r.id = b.id WHERE coalesce(b.k, 1000) > 1"
                    + ") l ORDER BY a.id, l.k";
            assertQuery(nonRejectLateral)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tk
                            1\t10
                            1\t20
                            2\t10
                            2\t20
                            """);

            bindVariableService.clear();
            bindVariableService.setInt(0, 5);
            final String bindRejectLateral = "SELECT a.id, l.k FROM a CROSS JOIN LATERAL ("
                    + "SELECT r.k FROM b JOIN b b2 ON b2.id = b.id AND b2.id = a.id"
                    + " RIGHT JOIN b r ON r.id = b.id WHERE (b.k + 1) > $1"
                    + ") l ORDER BY a.id, l.k";
            assertQuery(bindRejectLateral)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tk
                            1\t10
                            """);

            final String crossModelLateral = "SELECT a.id, l.k FROM a CROSS JOIN LATERAL ("
                    + "SELECT r.k FROM b JOIN b b2 ON b2.id = b.id AND b2.id = a.id"
                    + " RIGHT JOIN b r ON r.id = b.id WHERE b.k + r.k > 10"
                    + ") l ORDER BY a.id, l.k";
            assertQuery(crossModelLateral)
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tk
                            1\t10
                            """);
        });
    }

    @Test
    public void testNullRejectionLeftDeepOr() throws Exception {
        assertMemoryLeak(() -> {
            createBaseTables();
            assertQuery(buildLeftOrQuery(12, false))
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            id\tk
                            1\t10
                            """);
        });
    }

    @Test
    public void testNullRejectionMultiArgExpressionsSubQueriesAndErrors() throws Exception {
        assertMemoryLeak(() -> {
            createBaseTables();

            bindVariableService.clear();
            bindVariableService.setInt(0, 10);
            final String inWithBind = "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.id WHERE a.x IN (1, 1 + 2, $1)";
            assertQuery(inWithBind)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            id\tk
                            1\t10
                            """);

            final String inConst = "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.id WHERE a.x IN (1, 2 + 8, 3 + 4)";
            assertQuery(inConst)
                    .noLeakCheck()
                    .withBatchPlanContaining("Hash Join", "filter: a.x IN (1, 10, 7)")
                    .withBatchPlanNotContaining("Hash Right Join")
                    .assertsPlanContaining("filter: x in [1,7,10]");
            assertQuery(inConst)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            id\tk
                            1\t10
                            """);

            final String caseUnstable = "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.id"
                    + " WHERE CASE WHEN a.x = 10 THEN 1 + 2 WHEN a.x = 2 THEN rnd_int(0, 5, 0) ELSE 3 END > 0";
            assertQuery(caseUnstable)
                    .noLeakCheck()
                    .withBatchPlanContaining("Hash Right Join", "1 - filter: switch(a.x, 10, 3, 2, rnd_int(0, 5, 0), 3) > 0")
                    .withBatchPlanMatching("(?s)\\|\\s+\\d+ \\|[^\\n]*Table Scan\\s*\\| a\\s*\\|")
                    .assertsPlanNotContaining("Async Filter");

            final String caseQueryArg = "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.id"
                    + " WHERE CASE WHEN a.x >= (SELECT k FROM b LIMIT 1) THEN 1 ELSE 0 END > 0";
            assertQuery(caseQueryArg)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            id\tk
                            1\t10
                            """);

            final String queryRhs = "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.id WHERE a.x >= (SELECT k FROM b LIMIT 1)";
            assertQuery(queryRhs)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            id\tk
                            1\t10
                            """);
            final String queryLhs = "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.id WHERE (a.x >= (SELECT k FROM b LIMIT 1)) OR a.x = 10";
            assertQuery(queryLhs)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            id\tk
                            1\t10
                            """);

            final String constCase = "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.id"
                    + " WHERE a.x = CASE WHEN 1 = 2 THEN 5 ELSE 10 END";
            assertQuery(constCase)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            id\tk
                            1\t10
                            """);

            final String nonRejectBetween = "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.id"
                    + " WHERE coalesce(a.x, 1000) BETWEEN (1 + 0) AND (2000 + 0)";
            assertQuery(nonRejectBetween)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            id\tk
                            1\t10
                            null\t20
                            """);

            final String badRegexInWhere = "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.id WHERE a.flag = ('a' ~ '[')";
            assertExceptionNoLeakCheck(badRegexInWhere, 75, "Unclosed character class");

            final String badRegexOnCol = "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.id WHERE a.s ~ '['";
            assertExceptionNoLeakCheck(badRegexOnCol, 65, "Unclosed character class");

            final String nonBoolWhere = "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.id WHERE a.x + 1";
            assertExceptionNoLeakCheck(nonBoolWhere, 62, "boolean expression expected");

            final String unstableLhs = "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.id WHERE (rnd_int(0, 5, 0) + 1) = a.x";
            assertQuery(unstableLhs)
                    .noLeakCheck()
                    .withBatchPlanContaining("Hash Right Join", "1 - filter: rnd_int(0, 5, 0) + 1 = a.x")
                    .withBatchPlanMatching("(?s)\\|\\s+\\d+ \\|[^\\n]*Table Scan\\s*\\| a\\s*\\|")
                    .assertsPlanNotContaining("Async");
            final String twoExpensive = "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.id"
                    + " WHERE md5(a.s) IS NOT NULL AND sha256(a.s) IS NOT NULL";
            assertQuery(twoExpensive)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            id\tk
                            1\t10
                            """);

            final String spliceSql = "SELECT a.id, b.k FROM a SPLICE JOIN b WHERE a.x = 10";
            assertQuery(spliceSql)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            id\tk
                            1\t10
                            """);

            final String nonNullableSql = "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.id"
                    + " WHERE a.flag = false AND a.by = 0 AND a.sh = 0";
            assertQuery(nonNullableSql)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            id\tk
                            null\t20
                            """);
            final String nonNullableJoinKeySql = "SELECT a.id, r.id FROM a RIGHT JOIN"
                    + " (SELECT 1 id, true flag UNION ALL SELECT 2 id, false flag) r"
                    + " ON a.flag = r.flag WHERE a.flag = false";
            assertQuery(nonNullableJoinKeySql)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            id\tid1
                            null\t2
                            """);
        });
    }

    @Test
    public void testNullRejectionNonRejectingComparisons() throws Exception {
        assertMemoryLeak(() -> {
            createBaseTables();
            assertQuery("SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.id WHERE coalesce(a.x, 1000) > 5 AND coalesce(a.x, 1000) > 6")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            id\tk
                            1\t10
                            null\t20
                            """);
        });
    }

    @Test
    public void testNullRejectionRightDeepConstantOr() throws Exception {
        assertMemoryLeak(() -> {
            createBaseTables();
            assertQuery(buildRightDeepConstOrQuery(10, false))
                    .noLeakCheck()
                    .withBatchPlanContaining("Hash Join", "filter: a.x = 10")
                    .withBatchPlanNotContaining("Hash Right Join")
                    .assertsPlanContaining("filter: x=10");
            assertQuery(buildRightDeepConstOrQuery(10, false))
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            id\tk
                            1\t10
                            """);
            assertQuery(buildRightDeepConstOrQuery(10, true))
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            id\tk
                            null\t20
                            """);
        });
    }

    @Test
    public void testNullRejectionWidePredicates() throws Exception {
        assertMemoryLeak(() -> {
            final int maxCols = 128;
            final StringBuilder waDdl = new StringBuilder("CREATE TABLE wa (id INT");
            for (int i = 0; i < maxCols; i++) {
                waDdl.append(", c").append(i).append(" INT");
            }
            waDdl.append(", ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute(waDdl.toString());

            final StringBuilder wbwDdl = new StringBuilder("CREATE TABLE wbw (id INT, k INT");
            for (int i = 0; i < 64; i++) {
                wbwDdl.append(", b").append(i).append(" INT");
            }
            wbwDdl.append(", ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute(wbwDdl.toString());

            execute("CREATE TABLE wb (id INT, k INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE wc (id INT, k INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");

            final StringBuilder waIns = new StringBuilder("INSERT INTO wa VALUES ");
            appendWideRow(waIns, 1, maxCols, 1, false, "2024-01-01T00:00:00.000000Z");
            waIns.append(", ");
            appendWideRow(waIns, 2, maxCols, 1, true, "2024-01-01T01:00:00.000000Z");
            waIns.append(", ");
            appendWideRow(waIns, 3, maxCols, 0, false, "2024-01-01T02:00:00.000000Z");
            waIns.append(", ");
            appendWideRow(waIns, 5, maxCols, 1, false, "2024-01-01T04:00:00.000000Z");
            execute(waIns.toString());

            final StringBuilder wbwIns = new StringBuilder("INSERT INTO wbw VALUES ");
            appendWideBRow(wbwIns, 1, 10, 64, 1, false, "2024-01-01T00:00:00.000000Z");
            wbwIns.append(", ");
            appendWideBRow(wbwIns, 2, 20, 64, 1, true, "2024-01-01T01:00:00.000000Z");
            wbwIns.append(", ");
            appendWideBRow(wbwIns, 3, 30, 64, 0, false, "2024-01-01T02:00:00.000000Z");
            execute(wbwIns.toString());

            execute("""
                    INSERT INTO wb VALUES
                    (1, 10, '2024-01-01T00:00:00.000000Z'),
                    (2, 20, '2024-01-01T01:00:00.000000Z'),
                    (3, 30, '2024-01-01T02:00:00.000000Z'),
                    (4, 40, '2024-01-01T03:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO wc VALUES
                    (1, 100, '2024-01-01T00:00:00.000000Z'),
                    (2, 200, '2024-01-01T01:00:00.000000Z'),
                    (3, 300, '2024-01-01T02:00:00.000000Z')
                    """);

            final String wide64RightSql = buildWideBalancedArithQuery("RIGHT", "wa.c", 64, "> 0");
            final String wide64FullSql = buildWideBalancedArithQuery("FULL", "wa.c", 64, "> 0") + " ORDER BY wa.id";
            final String wide64BalancedOrSql = buildWideBalancedOrQuery(64) + " ORDER BY wa.id";
            final String wide64FlatOrSql = buildWideFlatOrQuery(64) + " ORDER BY wa.id";
            final String wide64BindSql = buildWideBalancedArithQuery("RIGHT", "wa.c", 64, "> $1");
            final String wide64AsofSql = "SELECT wa.id, wbw.k FROM wa ASOF JOIN wbw ON wa.id = wbw.id WHERE "
                    + buildBalancedSum("wbw.b", 0, 64) + " > 0";
            final String wide64LeftInnerSql = "SELECT wa.id, wbw.k, wc.k FROM wa LEFT JOIN wbw ON wa.id = wbw.id"
                    + " INNER JOIN wc ON wa.id = wc.id WHERE wbw.id = wc.id AND "
                    + buildBalancedSum("wbw.b", 0, 64) + " > 0";
            final String wide32OtherIneqSql = "SELECT wa.id, wb.k FROM wa ASOF JOIN wb ON wa.id = wb.id WHERE wb.k > (wa.c0 + WA.C0 + "
                    + buildBalancedSum("wa.c", 1, 32) + ")";
            final String caseDupSql = "SELECT wa.id, wb.k FROM wa RIGHT JOIN wb ON wa.id = wb.id WHERE (wa.c0 + WA.C0 + wa.C1 + WA.c1) > 2";

            final String badWideSql = "SELECT wa.id, wb.k FROM wa RIGHT JOIN wb ON wa.id = wb.id WHERE ("
                    + buildBalancedSum("wa.c", 0, 64) + " + no_such_wide_func(wa.c0)) > 0";
            assertExceptionNoLeakCheck(badWideSql, badWideSql.indexOf("no_such_wide_func"), "unknown function name: no_such_wide_func");

            assertQuery(wide64RightSql)
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanContaining("Hash Join Light")
                    .withBatchPlanContaining("Hash Join")
                    .withBatchPlanNotContaining("Hash Right Join")
                    .returns("""
                            id\tk
                            1\t10
                            """);
            assertQuery(wide64FullSql)
                    .noLeakCheck()
                    .returns("""
                            id\tk
                            1\t10
                            5\tnull
                            """);
            assertQuery(wide64BalancedOrSql)
                    .noLeakCheck()
                    .withPlanContaining("Hash Join Light")
                    .withBatchPlanContaining("Hash Join")
                    .withBatchPlanNotContaining("Hash Right Join")
                    .returns("""
                            id\tk
                            1\t10
                            2\t20
                            """);
            assertQuery(wide64FlatOrSql)
                    .noLeakCheck()
                    .withPlanContaining("Hash Join Light")
                    .withBatchPlanContaining("Hash Join")
                    .withBatchPlanNotContaining("Hash Right Join")
                    .returns("""
                            id\tk
                            1\t10
                            2\t20
                            """);
            assertQuery(wide64AsofSql)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            id\tk
                            1\t10
                            """);
            assertQuery(wide64LeftInnerSql)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            id\tk\tk1
                            1\t10\t100
                            """);
            assertQuery(wide32OtherIneqSql)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            id\tk
                            3\t30
                            """);
            assertQuery(caseDupSql)
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanContaining("Hash Join Light")
                    .withBatchPlanContaining("Hash Join")
                    .withBatchPlanNotContaining("Hash Right Join")
                    .returns("""
                            id\tk
                            1\t10
                            """);
            assertBindQuery(
                    wide64BindSql,
                    BindVarTuple.ok("int 0", "id\tk\n1\t10\n", s -> s.setInt(0, 0)),
                    BindVarTuple.ok("int 100", "id\tk\n", s -> s.setInt(0, 100)),
                    BindVarTuple.ok("int null", "id\tk\n", s -> s.setInt(0, Numbers.INT_NULL)),
                    BindVarTuple.ok("int -1", "id\tk\n1\t10\n3\t30\n", s -> s.setInt(0, -1))
            );

            execute("CREATE TABLE mt (id INT, i INT, l LONG, d DOUBLE, s VARCHAR, flag BOOLEAN, sh SHORT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO mt VALUES (1, 1, 2, 3.5, 'ok', true, 5, '2024-01-01T00:00:00.000000Z')");
            assertQuery("SELECT mt.id, wb.k FROM mt RIGHT JOIN wb ON mt.id = wb.id WHERE (mt.i + mt.l + mt.d > 0) AND length(mt.s) > 0")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanContaining("Hash Join Light")
                    .withBatchPlanContaining("Hash Join")
                    .withBatchPlanNotContaining("Hash Right Join")
                    .returns("""
                            id\tk
                            1\t10
                            """);
            assertQuery("SELECT mt.id, wb.k FROM mt RIGHT JOIN wb ON mt.id = wb.id WHERE (mt.i + mt.l > 0) OR (mt.flag = false AND mt.sh = 0) ORDER BY wb.k")
                    .noLeakCheck()
                    .returns("""
                            id\tk
                            1\t10
                            null\t20
                            null\t30
                            null\t40
                            """);
        });
    }

    @Test
    public void testNullRejectionWideSumAndNestedSubQuery() throws Exception {
        assertMemoryLeak(() -> {
            final StringBuilder ddl = new StringBuilder("CREATE TABLE wide (id INT");
            for (int i = 0; i < 18; i++) {
                ddl.append(", c").append(i).append(" INT");
            }
            ddl.append(", ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute(ddl.toString());
            execute("CREATE TABLE r (id INT, k INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO wide VALUES (1, 1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1, '2024-01-01T00:00:00.000000Z')");
            execute("INSERT INTO r VALUES (1, 10, '2024-01-01T00:00:00.000000Z'), (2, 20, '2024-01-01T01:00:00.000000Z')");

            final StringBuilder widePred = new StringBuilder("wide.c0");
            for (int i = 1; i < 18; i++) {
                widePred.append(" + wide.c").append(i);
            }
            final String wideSql = "SELECT wide.id, r.k FROM wide RIGHT JOIN r ON wide.id = r.id WHERE " + widePred + " = 18";
            final String smallSql = "SELECT wide.id, r.k FROM wide RIGHT JOIN r ON wide.id = r.id WHERE wide.c0 = 1";
            assertQuery(wideSql)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            id\tk
                            1\t10
                            """);
            assertQuery(smallSql)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            id\tk
                            1\t10
                            """);

            final String nestedSql = "SELECT sub.id, r2.k FROM ("
                    + "SELECT wide.id, coalesce(wide.c0, 0) AS v FROM wide RIGHT JOIN r ON wide.id = r.id"
                    + ") sub RIGHT JOIN r r2 ON sub.id = r2.id WHERE sub.v = 0";
            assertQuery(nestedSql)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            id\tk
                            """);
        });
    }

    @Test
    public void testOperandNullOnNullRowWithBindVariables() throws Exception {
        // < > and BETWEEN are false for a NULL operand whatever the bind variables hold, so an operand that
        // reads several columns of t0 and is NULL on its NULL row rejects that row in every execution of the
        // plan, as a bare column does. Over shape Y: r1 is (1, 0), r2 (2, 1) and r3 (NULL, 2).
        assertMemoryLeak(() -> {
            createTables();
            // c + k is 1 for r1 and 3 for r2: r2 three times for 2, r1 and r2 for 0, nothing for NULL
            assertBindCounts("SELECT count(*) " + Y_JOINS + " WHERE t0.c + t0.k > $1", true,
                    BindVarTuple.ok("2", "count\n3\n", s -> s.setInt(0, 2)),
                    BindVarTuple.ok("NULL", "count\n0\n", s -> s.setInt(0, Numbers.INT_NULL)),
                    BindVarTuple.ok("0", "count\n6\n", s -> s.setInt(0, 0))
            );
            // the operand on the right of <: c - k is 1 for r1 and r2
            assertBindCounts("SELECT count(*) " + Y_JOINS + " WHERE $1 < t0.c - t0.k", true,
                    BindVarTuple.ok("0", "count\n6\n", s -> s.setInt(0, 0)),
                    BindVarTuple.ok("NULL", "count\n0\n", s -> s.setInt(0, Numbers.INT_NULL))
            );
            assertBindCounts("SELECT count(*) " + Y_JOINS + " WHERE t0.c + t0.k BETWEEN $1 AND $2", true,
                    BindVarTuple.ok("1 and 3", "count\n6\n", s -> {
                        s.setInt(0, 1);
                        s.setInt(1, 3);
                    }),
                    BindVarTuple.ok("NULL and 3", "count\n0\n", s -> {
                        s.setInt(0, Numbers.INT_NULL);
                        s.setInt(1, 3);
                    })
            );
            // coalesce(NULL, NULL) is NULL: r2 (2) and r3 (2) three times each
            assertBindCounts("SELECT count(*) " + Y_JOINS + " WHERE coalesce(t0.c, t0.k) > $1", true,
                    BindVarTuple.ok("1", "count\n6\n", s -> s.setInt(0, 1)),
                    BindVarTuple.ok("NULL", "count\n0\n", s -> s.setInt(0, Numbers.INT_NULL))
            );
            // coalesce(NULL, 5) is 5 on the NULL row, which 5 > 4 keeps (r3 three times and the NULL row)
            // while 5 > 10 rejects: guarded by Conditional Filter at open time.
            assertConditionalBindCounts("SELECT count(*) " + Y_JOINS + " WHERE coalesce(t0.c, 5) > $1",
                    BindVarTuple.ok("4", "count\n4\n", s -> s.setInt(0, 4)),
                    BindVarTuple.ok("10", "count\n0\n", s -> s.setInt(0, 10))
            );
            // an interval IN with a bind variable gets a Conditional Filter over the interval scan: r1, r2
            // and r3 three times each
            assertConditionalBindCounts("SELECT count(*) " + Y_JOINS + " WHERE t0.ts IN $1",
                    BindVarTuple.ok("day", "count\n9\n", s -> s.setStr(0, "2024-01-05"))
            );
            // = holds for NULL = NULL, so a NULL value keeps the NULL row: r3 three times and the NULL row
            assertConditionalBindCounts("SELECT count(*) " + Y_JOINS + " WHERE t0.c - t0.k = $1",
                    BindVarTuple.ok("1", "count\n6\n", s -> s.setInt(0, 1)),
                    BindVarTuple.ok("NULL", "count\n4\n", s -> s.setInt(0, Numbers.INT_NULL))
            );
            // The SHORT column u of a holds 0 on its NULL row: 0 * 2 is 0, so -1 keeps the NULL row
            // while 15 rejects it; Conditional Filter switches per execution.
            createSubQueryJoinTables("INT", "1", "2");
            assertConditionalBindCounts("SELECT count(*) FROM a CROSS JOIN b RIGHT JOIN r ON r.k = a.id WHERE a.u * 2 > $1",
                    BindVarTuple.ok("-1", "count\n5\n", s -> s.setInt(0, -1)),
                    BindVarTuple.ok("15", "count\n2\n", s -> s.setInt(0, 15))
            );
        });
    }

    @Test
    public void testOtherPrefixTables() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            // non-equi prefix: r1 pairs with t1 rows 1 and 5, r2, r3 and r4 with 5; t2 row 1 matches
            // (r1, 1), and the other t2 rows become NULL rows
            assertIntervalScanCount("SELECT count(*) FROM t0 JOIN t1 ON t1.k > t0.k RIGHT JOIN t2 ON t2.k = t1.k WHERE t0.ts IN '2024-01-05'", 1);
            // keyed prefix: r1 and r2 join t1; t2 row 0 matches r1
            assertQuery("SELECT count(*) FROM t0 JOIN t1 ON t1.k = t0.k RIGHT JOIN t2 ON t2.k = t0.k WHERE t0.c = 1")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withPlanContaining("Hash Join Light", "filter: c=1")
                    .withPlanNotContaining("Filter filter: t0.c=1")
                    .withBatchPlanContaining("Hash Join", "filter: t0.c = 1")
                    .withBatchPlanNotContaining("Hash Right Join", "└─Filter")
                    .returns("count\n1\n");
            // a WHERE on t1 filters the t1 scan: r1, r2 and r3 once each with t1 row 1
            assertQuery("SELECT count(*) " + Y_JOINS + " WHERE t1.k = 1")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withPlanContaining("Hash Join Light", "filter: k=1")
                    .withPlanNotContaining("Filter filter: t1.k=1")
                    .withBatchPlanContaining("Hash Join", "filter: t1.k = 1")
                    .withBatchPlanNotContaining("Hash Right Join", "└─Filter")
                    .returns("count\n3\n");
        });
    }

    @Test
    public void testOuterJoinsReduced() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            createNullKeyTable();
            // {joins, predicate, the outer joins the plan keeps, from the top}
            final String[][] cases = {
                    {"t0 RIGHT JOIN t1 ON t1.k = t0.k", "t0.c = 1", ""},
                    {"t0 RIGHT JOIN t1 ON t1.k = t0.k", "t1.k = 1", "Right"},
                    {"t0 LEFT JOIN t1 ON t1.k = t0.k", "t1.k = 1", ""},
                    {"t0 LEFT JOIN t1 ON t1.k = t0.k", "t0.c = 1", "Left"},
                    {"t0 FULL JOIN t1 ON t1.k = t0.k", "t0.c = 1", "Left"},
                    {"t0 FULL JOIN t1 ON t1.k = t0.k", "t1.k = 1", "Right"},
                    {"t0 FULL JOIN t1 ON t1.k = t0.k", "t0.c = 1 AND t1.k = 0", ""},
                    // a conjunct over both sides
                    {"t0 FULL JOIN t1 ON t1.k = t0.k", "t0.c + t1.k = 3", ""},
                    {"t0 FULL JOIN t1 ON t1.k = t0.k", "t0.c > t1.k", ""},
                    {"t0 FULL JOIN t1 ON t1.k = t0.k", "coalesce(t0.c, t1.k) = 1", "Full"},
                    {"t0 FULL JOIN t1 ON t1.k = t0.k", "t0.c = t1.k", "Full"},
                    // a residual of the ON clause, over both sides or over one
                    {"t0 RIGHT JOIN t1 ON t1.k = t0.k AND t1.k < t0.c", "t0.c = 1", ""},
                    {"t0 RIGHT JOIN t1 ON t1.k = t0.k AND t0.s = 'a'", "t0.c = 1", ""},
                    {"t0 FULL JOIN t1 ON t1.k = t0.k AND t1.k < t0.c", "t0.c = 1", "Left"},
                    {"t0 FULL JOIN t1 ON t1.k = t0.k AND t1.k < t0.c", "t1.k = 0", "Right"},
                    // no key, and no condition
                    {"t0 RIGHT JOIN t1 ON t1.k > t0.k", "t0.c = 1", ""},
                    {"t0 FULL JOIN t1 ON t1.k > t0.k", "t0.c = 1 AND t1.k = 5", ""},
                    {"t0 LEFT JOIN t1 ON t1.k > t0.k", "t1.k = 5", ""},
                    // the conjunct reads t0 alone, and the join keeps each row of t0 when t1 is empty
                    {"t0 LEFT JOIN t1 ON true", "t0.c = 1", "Left"},
                    {"t0 LEFT JOIN t1 ON true", "t1.k = 1", ""},
                    {"t0 RIGHT JOIN t1 ON true", "t0.c = 1", ""},
                    {"t0 FULL JOIN t1 ON true", "t0.c = 1 AND t1.k = 1", ""},
                    // several joins
                    {"t0 RIGHT JOIN t1 ON t1.k = t0.k RIGHT JOIN t2 ON t2.k = t1.k", "t0.c = 1", ""},
                    {"t0 RIGHT JOIN t1 ON t1.k = t0.k RIGHT JOIN t2 ON t2.k = t1.k", "t1.k = 1", "Right"},
                    {"t0 LEFT JOIN t1 ON t1.k = t0.k LEFT JOIN t2 ON t2.k = t1.k", "t2.k = 1", "Left"},
                    {"t0 FULL JOIN t1 ON t1.k = t0.k FULL JOIN t3 ON t3.k = t0.c", "t0.c = 1", "Left,Left"},
                    // NULL equals NULL, so the key of a later join keeps the rows the first NULL-extends
                    {"t0 RIGHT JOIN t1 ON t1.k = t0.k JOIN t3 ON t3.k = t0.c", "t1.k > 0", "Right"},
            };
            for (String[] testCase : cases) {
                final String columns = testCase[0].contains("t2 ") ? "t0.c, t0.k, t1.k k1, t2.k k2"
                        : testCase[0].contains("t3 ") ? "t0.c, t0.k, t1.k k1, t3.k k2" : "t0.c, t0.k, t1.k k1, 0 k2";
                final String fenced = "(SELECT " + columns + " FROM " + testCase[0] + " LIMIT 1_000_000_000) WHERE "
                        + testCase[1].replace("t0.", "").replace("t1.k", "k1").replace("t2.k", "k2");
                final String sql = "SELECT " + columns + " FROM " + testCase[0] + " WHERE " + testCase[1] + " ORDER BY 1, 2, 3, 4";
                Assert.assertEquals(sql, testCase[2], outerJoinsOf(sql));
                assertSqlCursors("SELECT * FROM " + fenced + " ORDER BY 1, 2, 3, 4", sql);
                // the filter over a sub-query and over a CTE
                final String filter = " WHERE " + testCase[1].replace("t0.", "").replace("t1.k", "k1").replace("t2.k", "k2") + " ORDER BY 1, 2, 3, 4";
                final String subQuery = "SELECT * FROM (SELECT " + columns + " FROM " + testCase[0] + ')' + filter;
                Assert.assertEquals(subQuery, testCase[2], outerJoinsOf(subQuery));
                assertSqlCursors(sql, subQuery);
                assertSqlCursors(sql, "WITH j AS (SELECT " + columns + " FROM " + testCase[0] + ") SELECT * FROM j" + filter);
            }
        });
    }

    @Test
    public void testPageFrames() throws Exception {
        // more t0 rows than one page frame; a conjunct false on NULL drops every NULL row, so the
        // RIGHT join returns the rows of the INNER join
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 16);
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t0 AS (SELECT CASE WHEN x % 7 = 0 THEN NULL ELSE (x % 5)::int END c, (x % 10)::int k,"
                    + " timestamp_sequence('2024-01-04', 600_000_000) ts FROM long_sequence(1_000)) TIMESTAMP(ts) PARTITION BY DAY");
            createJoinedTables();
            for (String predicate : new String[]{"t0.c = 1", "t0.ts IN '2024-01-05'", "t0.c > 2 AND t0.ts < '2024-01-06'"}) {
                assertSqlCursors(
                        "SELECT count(*) FROM t0 CROSS JOIN t1 JOIN t2 ON t2.k = t0.k WHERE " + predicate,
                        "SELECT count(*) " + Y_JOINS + " WHERE " + predicate
                );
                assertScanFiltered("SELECT count(*) " + Y_JOINS + " WHERE " + predicate, true);
            }
        });
    }

    @Test
    public void testParquetPartition() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            execute("ALTER TABLE t0 CONVERT PARTITION TO PARQUET LIST '2024-01-05'");
            assertIntervalScanCount("SELECT count(*) " + X_JOINS + " WHERE t0.ts IN '2024-01-05'", 6);
            assertIntervalScanCount("SELECT count(*) " + X_FULL_JOINS + " WHERE t0.ts IN '2024-01-05'", 9);
        });
    }

    @Test
    public void testReducedJoinOnTimestampsOfTwoPrecisions() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE a (c INT, ts TIMESTAMP)");
            execute("INSERT INTO a VALUES (1, '2024-01-01T00:00:00.000001Z'), (2, '2024-01-02T00:00:00.000000Z'), (1, NULL)");
            execute("CREATE TABLE b (v INT, ts TIMESTAMP_NS)");
            execute("""
                    INSERT INTO b VALUES
                    (10, '2024-01-01T00:00:00.000001000Z'),
                    (11, '2024-01-01T00:00:00.000001001Z'),
                    (20, '2024-01-02T00:00:00.000000000Z'),
                    (30, NULL)
                    """);
            for (String join : new String[]{"RIGHT", "FULL", "INNER"}) {
                final String sql = "SELECT a.c, b.v FROM a " + join + " JOIN b ON a.ts = b.ts WHERE a.c = 1 AND b.v > 0 ORDER BY b.v";
                Assert.assertEquals(sql, "", outerJoinsOf(sql));
                assertQuery(sql)
                        .noLeakCheck()
                        .inferRandomAccess()
                        .sizeMayVary()
                        .returns("""
                                c\tv
                                1\t10
                                1\t30
                                """);
            }
        });
    }

    @Test
    public void testReducedJoinProvidesNoTimestamp() throws Exception {
        // which query has a designated timestamp follows from the text, not from what a conjunct lets the plan do
        assertMemoryLeak(() -> {
            createTables();
            final String joins = " FROM t0 RIGHT JOIN t1 ON t1.k = t0.k WHERE t0.c = 1";
            Assert.assertEquals("", outerJoinsOf("SELECT t0.ts" + joins));
            try (RecordCursorFactory factory = select("SELECT t0.ts, t1.k" + joins)) {
                Assert.assertEquals(-1, factory.getMetadata().getTimestampIndex());
            }
            assertQuery("SELECT t0.ts, count()" + joins + " SAMPLE BY 1d ALIGN TO FIRST OBSERVATION")
                    .noLeakCheck()
                    .failsWith("TIMESTAMP column is required but not provided");
            assertQuery("SELECT t0.ts, t1.k" + joins)
                    .noLeakCheck()
                    .inferRandomAccess()
                    .sizeMayVary()
                    .returns("""
                            ts\tk
                            2024-01-05T01:00:00.000000Z\t0
                            """);
        });
    }

    @Test
    public void testReducedJoinUnderFunctionsOfVariableSize() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE a (id INT, s STRING, j VARCHAR, arr DOUBLE[])");
            execute("""
                    INSERT INTO a VALUES
                    (1, 'abc', '{"n": 5, "t": "x"}', ARRAY[3.0, 1.0]),
                    (2, NULL, NULL, NULL)
                    """);
            execute("CREATE TABLE b (id INT)");
            execute("INSERT INTO b VALUES (1), (2), (3)");
            for (String predicate : new String[]{
                    "regexp_replace(a.s, 'b', 'x') = 'axc'",
                    "json_extract(a.j, '$.t') = 'x'",
                    "json_extract(a.j, '$.n')::INT = 5",
                    "array_sort(a.arr)[1] = 1.0",
                    "md5(a.s) = '900150983cd24fb0d6963f7d28e17f72'"
            }) {
                final String sql = "SELECT a.id, b.id id1 FROM a RIGHT JOIN b ON b.id = a.id WHERE " + predicate;
                Assert.assertEquals(sql, "", outerJoinsOf(sql));
                assertQuery(sql)
                        .noLeakCheck()
                        .inferRandomAccess()
                        .sizeMayVary()
                        .returns("""
                                id\tid1
                                1\t1
                                """);
            }
            // a bind variable may be NULL, so the join stays and only the comparison over it takes a copy of the filter
            bindVariableService.clear();
            bindVariableService.setInt(0, 1);
            bindVariableService.setStr(1, "axc");
            assertQuery("SELECT a.id, b.id id1 FROM a RIGHT JOIN b ON b.id = a.id WHERE a.id = $1 AND regexp_replace(a.s, 'b', 'x') = $2")
                    .noLeakCheck()
                    .inferRandomAccess()
                    .withPlanContaining("Hash Right Outer Join", "Conditional Filter guard: null=$0::int", "filter: id=$0::int")
                    .withBatchPlanContaining("Hash Right Join", "Conditional Filter", "guard: null = $1", "filter: id = $1")
                    .returns("""
                            id\tid1
                            1\t1
                            """);
        });
    }

    @Test
    public void testSetOperations() throws Exception {
        // distinct t2.k over the rows of the interval: 0 and 1
        assertMemoryLeak(() -> {
            createTables();
            final String rows = "SELECT t2.k " + X_JOINS + " WHERE t0.ts IN '2024-01-05'";
            assertQuery("SELECT count(*) FROM (" + rows + " UNION ALL " + rows + ")")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withPlanContaining("Interval forward scan on: t0")
                    .withBatchPlanContaining("Interval Scan | t0")
                    .returns("count\n12\n");
            assertQuery(rows + " EXCEPT SELECT 0")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanContaining("Interval forward scan on: t0")
                    .withBatchPlanContaining("Interval Scan | t0")
                    .returns("k\n1\n");
            assertQuery(rows + " INTERSECT SELECT 1")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanContaining("Interval forward scan on: t0")
                    .withBatchPlanContaining("Interval Scan | t0")
                    .returns("k\n1\n");
        });
    }

    @Test
    public void testSeveralColumns() throws Exception {
        // A conjunct that reads several columns of t0 evaluates on the NULL row of t0, where all of them are
        // NULL. Over shape Y, r1 (c 1, k 0, s 'a'), r2 (2, 1, 'b') and r3 (NULL, 2, NULL) match three times
        // each, and t2 row 9 adds the NULL row. The LIMIT-fenced reference of
        // testMatchesLimitFencedReference() returns the same counts.
        assertMemoryLeak(() -> {
            createTables();
            // false on the NULL row: NULL + NULL > 2 does not hold, so the scan carries a copy
            assertScanFilteredCount("SELECT count(*) " + Y_JOINS + " WHERE t0.c + t0.k > 2", 3, true);
            // NULL != NULL does not hold either, while NULL != 2 does: r1, r2 and r3
            assertScanFilteredCount("SELECT count(*) " + Y_JOINS + " WHERE t0.c != t0.k", 9, true);
            // a SYMBOL and an INT column: r1 and r2
            assertScanFilteredCount("SELECT count(*) " + Y_JOINS + " WHERE t0.s = 'a' OR t0.c = 2", 6, true);
            // one column read twice, in either case: r1 and r2
            assertScanFilteredCount("SELECT count(*) " + Y_JOINS + " WHERE T0.C * t0.c > 0", 6, true);
            // length(NULL) is -1, and -1 + NULL is NULL: r1
            assertScanFilteredCount("SELECT count(*) " + Y_JOINS + " WHERE length(t0.s) + t0.c = 2", 3, true);
            // a TIMESTAMP and an INT column: r2 two days on
            assertScanFilteredCount("SELECT count(*) " + Y_JOINS + " WHERE dateadd('d', t0.c, t0.ts) > '2024-01-06T01:30'", 3, true);
            assertScanFilteredCount("SELECT count(*) " + Y_JOINS + " WHERE t0.c + t0.k BETWEEN 1 AND 3", 6, true);
            // coalesce(NULL, NULL) is NULL: r2 and r3 (2)
            assertScanFilteredCount("SELECT count(*) " + Y_JOINS + " WHERE coalesce(t0.c, t0.k) > 1", 6, true);
            // 5 + NULL is NULL on the NULL row: r3 (5 + 2)
            assertScanFilteredCount("SELECT count(*) " + Y_JOINS + " WHERE coalesce(t0.c, 5) + t0.k > 6", 3, true);
            // the conjunct of two columns takes the other conjunct of t0 along, which is true on the NULL
            // row on its own: r2
            assertScanFilteredCount("SELECT count(*) " + Y_JOINS + " WHERE t0.c + t0.k > 0 AND t0.s != 'a'", 3, true);
            assertQuery("SELECT count(*) " + Y_JOINS + " WHERE t0.c + t0.k > 0 AND t0.s != 'a'")
                    .noLeakCheck()
                    .withBatchPlanContaining("filter: t0.c + t0.k > 0 AND t0.s != 'a'")
                    .assertsPlanContaining("filter: (0<c+k and s!='a')");
            // true on the NULL row, so the scan carries no copy: NULL = NULL holds, r3 fails it
            assertScanFilteredCount("SELECT count(*) " + Y_JOINS + " WHERE t0.c = t0.k", 1, false);
            // NULL >= NULL holds: r1, r2 and the NULL row
            assertScanFilteredCount("SELECT count(*) " + Y_JOINS + " WHERE t0.c >= t0.k", 7, false);
            // coalesce(NULL, NULL, 1) is 1: r1 and the NULL row
            assertScanFilteredCount("SELECT count(*) " + Y_JOINS + " WHERE coalesce(t0.c, t0.k, 1) = 1", 4, false);
            // r2, r3 and the NULL row
            assertScanFilteredCount("SELECT count(*) " + Y_JOINS + " WHERE t0.c IS NULL OR t0.k = 1", 7, false);
            // the optimiser plans NOT (x = 1) as x != 1, and NULL != 1 holds: r3 and the NULL row
            assertScanFilteredCount("SELECT count(*) " + Y_JOINS + " WHERE NOT (t0.c - t0.k = 1)", 4, false);
            // over a FULL join, which NULL-extends t0 for t2 rows 2 and 9: r1 and r2 with each t1 row
            assertScanFilteredCount("SELECT count(*) " + X_FULL_JOINS + " WHERE t0.c - t0.k = 1", 6, true);
            assertScanFilteredCount("SELECT count(*) " + X_FULL_JOINS + " WHERE t0.c = t0.k", 2, false);
            // the WHERE of a sub-query moves into the join level, see moveWhereInsideSubQueries()
            assertScanFilteredCount("SELECT count(*) FROM (SELECT t0.c, t0.k " + Y_JOINS + ") WHERE c - k = 1", 6, true);
            assertScanFilteredCount("SELECT count(*) FROM (SELECT t0.c, t0.k " + Y_JOINS + ") WHERE c = k", 1, false);

            // The SHORT column u of a has no NULL and holds 0 on the NULL row of a, next to the NULL of the
            // INT columns v and id. r rows 1 and 2 match a rows 1 (v 100, u 7) and 2 (v 200, u 8), each
            // twice over b, and r row 9 turns into the NULL row.
            createSubQueryJoinTables("INT", "1", "2");
            final String abJoins = "FROM a CROSS JOIN b RIGHT JOIN r ON r.k = a.id";
            // 0 + NULL is NULL: a row 2
            assertScanFilteredCount("SELECT count(*) " + abJoins + " WHERE a.u + a.v > 150", 2, true);
            // 0 * NULL is NULL: a row 2
            assertScanFilteredCount("SELECT count(*) " + abJoins + " WHERE a.u * a.id = 16", 2, true);
            // u = 0 holds on the NULL row: a row 2 and the NULL row
            assertScanFilteredCount("SELECT count(*) " + abJoins + " WHERE a.u = 0 OR a.v > 150", 3, false);
        });
    }

    @Test
    public void testSpliceJoinNotCopied() throws Exception {
        // SPLICE pairs each row with the prevailing row of the other side, so a filter on the scan of
        // sa would change which sa row prevails
        assertMemoryLeak(() -> {
            execute("CREATE TABLE sa (c INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO sa VALUES (1, '2024-01-05T00:00:01.000000Z'), (2, '2024-01-05T00:00:02.000000Z')");
            execute("CREATE TABLE sb (v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO sb VALUES (10, '2024-01-05T00:00:01.500000Z'), (20, '2024-01-05T00:00:02.500000Z')");
            final String sql = "SELECT sa.c, sb.v FROM sa SPLICE JOIN sb WHERE sa.c = 1";
            assertSqlCursors("SELECT * FROM (SELECT sa.c, sb.v FROM sa SPLICE JOIN sb LIMIT 1_000_000_000) WHERE c = 1", sql);
            assertQuery(sql)
                    .noLeakCheck()
                    .withBatchPlanContaining("Filter", "Splice Join", "1 - filter: sa.c = 1")
                    .withBatchPlanMatching("(?s)\\|\\s+\\d+ \\|[^\\n]*Table Scan\\s*\\| sa\\s*\\|")
                    .assertsPlanNotContaining("filter: c=1");
        });
    }

    @Test
    public void testSubQueryColumnOfJoinedTableWithNullFiltersScan() throws Exception {
        // s reads u or w of b, the second table of the join in s. Both are INT, which has NULL, so s.u < 5
        // and s.w < 5 are false on the row that the outer join NULL-extends, and filter the scan of b. a, the
        // first table, holds u as SHORT, which has no NULL, and has no w: typed by a, neither conjunct
        // filtered the scan. r 2 matches the b row with 3, which alone passes; r 1 matches the b row with
        // 10, and r 9 none. When b is a sub-query, its column gives the type.
        assertMemoryLeak(() -> {
            createSubQueryJoinTables("SHORT", "10", "3");
            for (String join : new String[]{"RIGHT", "FULL"}) {
                for (String column : new String[]{"u", "w"}) {
                    for (String joined : new String[]{"b", "(SELECT id, u, w, k FROM b) b"}) {
                        assertSubQueryRows(
                                "SELECT s.%1$s, s.k, r.k FROM (SELECT b.%1$s, b.k FROM a JOIN %2$s ON a.id = b.id) s %3$s JOIN r ON s.k = r.k"
                                        .formatted(column, joined, join) + " WHERE s." + column + " < 5 ORDER BY r.k",
                                true,
                                column + "\tk\tk1\n3\t2\t2\n"
                        );
                    }
                }
            }
        });
    }

    @Test
    public void testSubQueryColumnOfJoinedTableWithoutNullKeepsScan() throws Exception {
        // s reads v of b, the second table of the join in s: SHORT, BYTE or BOOLEAN, which have no NULL, so
        // the row that the outer join NULL-extends holds 0 or false. a, the first table, holds v as INT.
        // Typed by a.v, a conjunct that passes 0 or false looked false on that row, and its copy dropped the
        // b row that r 1 matches: the outer join then NULL-extended r 1, and the WHERE kept that row too.
        // r 9 matches no b row, and r 2 matches the b row with 3 or false.
        assertMemoryLeak(() -> {
            for (String type : new String[]{"SHORT", "BYTE"}) {
                createSubQueryJoinTables(type, "10", "3");
                assertSubQueryForms("%s < 5", false, "%s\tk\tk1\n3\t2\t2\n0\tnull\t9\n");
                assertSubQueryForms("%s = 0", false, "%s\tk\tk1\n0\tnull\t9\n");
                // passes 0 for any positive value of $1; Conditional Filter keeps the filter on s
                // (never pushed into b) and skips it at runtime when $1 = 5.
                bindVariableService.clear();
                bindVariableService.setInt(0, 5);
                assertSubQueryForms("%s < $1", ScanFilterMode.CONDITIONAL, "%s\tk\tk1\n3\t2\t2\n0\tnull\t9\n");
                // false on 0, so the copy filters b
                assertSubQueryForms("%s > 5", true, "%s\tk\tk1\n10\t1\t1\n");
            }
            createSubQueryJoinTables("BOOLEAN", "true", "false");
            assertSubQueryForms("%s::int = 0", false, "%s\tk\tk1\nfalse\t2\t2\nfalse\tnull\t9\n");
            // false on false, so the copy filters b
            assertSubQueryForms("%s::int = 1", true, "%s\tk\tk1\ntrue\t1\t1\n");
        });
    }

    @Test
    public void testSubQueryCopiesConjunctTrueOnNullAlongWithNullRejecting() throws Exception {
        // c != 1 is true on the NULL row, but ts IN rejects it, so both filter the t0 scan:
        // r2 and r3 twice each; r1 fails c != 1, r4 and the NULL rows of t2 rows 2 and 9 fail ts IN
        assertMemoryLeak(() -> {
            createTables();
            final String sql = "SELECT count(*) FROM (SELECT t0.c, t0.ts " + X_JOINS + ") WHERE c != 1 AND ts IN '2024-01-05'";
            assertCount(sql, 4);
            final String belowJoins = plansBelowJoins(sql);
            Assert.assertTrue(belowJoins, belowJoins.contains(isBatchEngine() ? "filter: t0.c != 1" : "filter: c!=1\n"));
            Assert.assertTrue(belowJoins, belowJoins.contains(isBatchEngine() ? "Interval Scan" : "Interval forward scan on: t0"));
        });
    }

    @Test
    public void testSubQueryRenamedColumnFiltersScan() throws Exception {
        // s names w of b x. Its projection maps the name w that it reads to x, which gives s.x the INT type of
        // b.w: s.x < 5 is false on the row that the outer join NULL-extends, and filters the scan of b. r 2
        // matches the b row with 3, which alone passes; r 1 matches the b row with 10, and r 9 none.
        assertMemoryLeak(() -> {
            createSubQueryJoinTables("SHORT", "10", "3");
            for (String join : new String[]{"RIGHT", "FULL"}) {
                assertSubQueryRows(
                        "SELECT s.x, s.k, r.k FROM (SELECT w x, k FROM b) s " + join + " JOIN r ON s.k = r.k WHERE s.x < 5 ORDER BY r.k",
                        true,
                        "x\tk\tk1\n3\t2\t2\n"
                );
            }
        });
    }

    @Test
    public void testSubQueryUnstableConjunctNotCopiedNextToNullRejecting() throws Exception {
        // c = 1 rejects the NULL row and filters the t0 scan; rnd_int() changes per call, so its
        // conjunct stays above the join only
        assertMemoryLeak(() -> {
            createTables();
            final String belowJoins = plansBelowJoins("SELECT count(*) FROM (SELECT t0.c, t0.k, t0.ts " + Y_JOINS
                    + ") WHERE c = 1 AND k < rnd_int(0, 2, 0)");
            Assert.assertTrue(belowJoins, belowJoins.contains(isBatchEngine() ? "filter: t0.c = 1" : "filter: c=1\n"));
            Assert.assertFalse(belowJoins, belowJoins.contains("rnd_int"));
        });
    }

    @Test
    public void testTrailingLatestOn() throws Exception {
        // LATEST ON on t0 itself picks a -> (c 2) and b -> (c 1); the copy filters those rows, not the
        // scan below LATEST ON, which would pick the older a row (c 1) and count 4
        assertMemoryLeak(() -> {
            createLatestOnTables();
            for (String join : new String[]{"RIGHT", "FULL"}) {
                assertLatestOnFilteredAfterLatestBy("SELECT count(*) FROM t0 CROSS JOIN t1 " + join
                        + " JOIN t2 ON t2.k = t1.k WHERE t0.c = 1 LATEST ON ts PARTITION BY k", 2);
            }
            // with only the a rows, the latest one fails c = 1
            execute("CREATE TABLE t0a AS (SELECT * FROM t0 WHERE k = 'a') TIMESTAMP(ts) PARTITION BY DAY");
            for (String join : new String[]{"RIGHT", "FULL"}) {
                assertCount("SELECT count(*) FROM t0a t0 CROSS JOIN t1 " + join
                        + " JOIN t2 ON t2.k = t1.k WHERE t0.c = 1 LATEST ON ts PARTITION BY k", 0);
                assertCount("SELECT count(*) FROM t0a t0 LATEST BY k CROSS JOIN t1 " + join
                        + " JOIN t2 ON t2.k = t1.k WHERE t0.c = 1", 0);
            }
        });
    }

    @Test
    public void testThrowingStringConversionInequalityNotSwallowed() throws Exception {
        // Strict < / > predicates whose opposite operand can throw ImplicitCastException on
        // NULL-extended rows (STRING/VARCHAR binds against numeric/temporal/IPv4 columns,
        // string-returning runtime or constant functions like cast(now() as string)/concat/to_str/lower,
        // nested throwing casts such as 1 + $1 or explicit cast($1 as decimal), E'...' escape literals,
        // and out-of-range microsecond timestamps against TIMESTAMP_NS) must not downgrade RIGHT/FULL
        // joins and silently return 0 rows.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE a_empty (k INT, x INT, l LONG, f FLOAT, dbl DOUBLE, ts TIMESTAMP, ts_ns TIMESTAMP_NS, d DATE, ip IPv4, dec DECIMAL(10, 2), s VARCHAR)");
            execute("CREATE TABLE a_unmatched (k INT, x INT, ts TIMESTAMP, s VARCHAR)");
            execute("INSERT INTO a_unmatched VALUES (99, 10, '2024-01-01T00:00:00.000000Z', '10')");
            execute("CREATE TABLE a_ts (k INT, x INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO a_ts VALUES (99, 10, '2024-01-01T00:00:00.000000Z')");
            execute("CREATE TABLE b (k INT)");
            execute("INSERT INTO b VALUES (2)");
            execute("CREATE TABLE b_empty (k INT)");

            // STRING and VARCHAR bind variables on empty left table (RIGHT and FULL)
            for (boolean useVarchar : new boolean[]{false, true}) {
                bindVariableService.clear();
                if (useVarchar) {
                    bindVariableService.setVarchar(0, new Utf8String("not_a_number"));
                } else {
                    bindVariableService.setStr(0, "not_a_number");
                }
                for (String sql : new String[]{
                        "SELECT a.k, b.k FROM a_empty a RIGHT JOIN b ON a.k = b.k WHERE a.x < $1",
                        "SELECT a.k, b.k FROM a_empty a RIGHT JOIN b ON a.k = b.k WHERE a.x > $1",
                        "SELECT a.k, b.k FROM a_empty a FULL JOIN b ON a.k = b.k WHERE a.x < $1",
                        "SELECT a.k, b.k FROM a_empty a RIGHT JOIN b ON a.k = b.k WHERE (a.x + 0) < $1",
                        "SELECT a.k, b.k FROM a_empty a RIGHT JOIN b ON a.k = b.k WHERE a.x < (1 + $1)",
                        "SELECT a.k, b.k FROM a_empty a RIGHT JOIN b ON a.k = b.k WHERE a.l < $1",
                        "SELECT a.k, b.k FROM a_empty a RIGHT JOIN b ON a.k = b.k WHERE a.f < $1",
                        "SELECT a.k, b.k FROM a_empty a RIGHT JOIN b ON a.k = b.k WHERE a.dbl < $1",
                        "SELECT a.k, b.k FROM a_empty a RIGHT JOIN b ON a.k = b.k WHERE a.ts < $1",
                        "SELECT a.k, b.k FROM a_empty a RIGHT JOIN b ON a.k = b.k WHERE a.d < $1",
                        "SELECT a.k, b.k FROM a_empty a RIGHT JOIN b ON a.k = b.k WHERE a.ip < $1",
                        "SELECT a.k, b.k FROM a_empty a RIGHT JOIN b ON a.k = b.k WHERE a.dec < cast($1 as decimal(10, 2))",
                        "SELECT a.k, b.k FROM a_ts a RIGHT JOIN b ON a.k = b.k WHERE a.x < $1 AND a.k != 99"
                }) {
                    assertThrowsImplicitCast(sql);
                }
            }

            // Cached plan compiled with a valid STRING bind must still throw when rebound to an invalid string
            bindVariableService.clear();
            bindVariableService.setStr(0, "100");
            try (RecordCursorFactory factory = select("SELECT a.k, b.k FROM a_empty a RIGHT JOIN b ON a.k = b.k WHERE a.x < $1")) {
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    Assert.assertFalse(cursor.hasNext());
                }
                bindVariableService.clear();
                bindVariableService.setStr(0, "not_a_number");
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    while (cursor.hasNext()) {
                        // force evaluation
                    }
                    Assert.fail("Expected ImplicitCastException after rebind to unparseable STRING");
                } catch (ImplicitCastException expected) {
                    // expected
                }
            }

            // Explicit throwing cast from CHAR bind variable and out-of-range TIMESTAMP against TIMESTAMP_NS
            bindVariableService.clear();
            bindVariableService.setChar(0, 'x');
            assertThrowsImplicitCast("SELECT a.k, b.k FROM a_empty a RIGHT JOIN b ON a.k = b.k WHERE a.x < cast($1 as int)");

            bindVariableService.clear();
            bindVariableService.setTimestamp(0, 253_402_214_400_000_000L); // 9999-12-31 microsecond timestamp
            assertThrowsImplicitCast("SELECT a.k, b.k FROM a_empty a RIGHT JOIN b ON a.k = b.k WHERE a.ts_ns < $1");

            // Runtime & constant string-returning functions (cast(now() as string), concat, to_str, lower)
            // and Postgres E'...' escape string literals: must throw even with non-empty a_unmatched.
            bindVariableService.clear();
            bindVariableService.setStr(0, "not_a_number");
            for (String sql : new String[]{
                    "SELECT a.k, b.k FROM a_empty a RIGHT JOIN b ON a.k = b.k WHERE a.x < E'not_a_number'",
                    "SELECT a.k, b.k FROM a_empty a RIGHT JOIN b ON a.k = b.k WHERE a.x < cast(now() as string)",
                    "SELECT a.k, b.k FROM a_unmatched a RIGHT JOIN b ON a.k = b.k WHERE a.x < cast(now() as string)",
                    "SELECT a.k, b.k FROM a_unmatched a RIGHT JOIN b ON a.k = b.k WHERE a.x < cast(now() as varchar)",
                    "SELECT a.k, b.k FROM a_empty a FULL JOIN b ON a.k = b.k WHERE a.x < cast(now() as string)",
                    "SELECT a.k, b.k FROM a_unmatched a RIGHT JOIN b ON a.k = b.k WHERE a.x < concat('x', cast(now() as string))",
                    "SELECT a.k, b.k FROM a_unmatched a RIGHT JOIN b ON a.k = b.k WHERE a.x < concat('x', $1)",
                    "SELECT a.k, b.k FROM a_unmatched a RIGHT JOIN b ON a.k = b.k WHERE a.x < to_str(now(), 'yyyy-MM-dd')",
                    "SELECT a.k, b.k FROM a_unmatched a RIGHT JOIN b ON a.k = b.k WHERE a.x < lower(cast(now() as string))",
                    "SELECT a.k, b.k FROM a_unmatched a RIGHT JOIN b ON a.k = b.k WHERE a.ts < concat('bad_', cast(now() as string))",
                    "SELECT a.k, b.k FROM a_empty a RIGHT JOIN b ON a.k = b.k WHERE a.x < concat('a', 'b')",
                    "SELECT a.k, b.k FROM a_empty a RIGHT JOIN b ON a.k = b.k WHERE a.x < to_str(0::timestamp, 'yyyy-MM-dd')"
            }) {
                assertThrowsImplicitCast(sql);
            }

            // Empty right table with unparseable bind must still return 0 rows without throwing
            bindVariableService.clear();
            bindVariableService.setStr(0, "not_a_number");
            assertQuery("SELECT a.k, b.k FROM a_empty a RIGHT JOIN b_empty b ON a.k = b.k WHERE a.x < $1")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("k\tk1\n");
            // Composite runtime-constant (1 + $1) folds via RuntimeConstFunction; empty or guarded
            // outer joins must still return 0 rows without throwing in init().
            assertQuery("SELECT a.k, b.k FROM a_empty a RIGHT JOIN b_empty b ON a.k = b.k WHERE a.x < (1 + $1)")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("k\tk1\n");
            assertQuery("SELECT a.k, b.k FROM a_empty a RIGHT JOIN b ON a.k = b.k WHERE a.k IS NOT NULL AND a.x < (1 + $1)")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("k\tk1\n");
            assertQuery("SELECT a.k, b.k FROM a_empty a RIGHT JOIN b ON a.k = b.k WHERE CASE WHEN a.x IS NOT NULL THEN a.x < (1 + $1) ELSE false END")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("k\tk1\n");

            // Conditional Filter with guarded composite runtime-constant: when $2 = 1 rejects the
            // NULL row, short-circuiting skips (1 + $1) on both the probe and real rows; when $2 is
            // NULL, the NULL-extended row reaches (1 + $1) and throws ImplicitCastException.
            bindVariableService.clear();
            bindVariableService.setStr(0, "not_a_number");
            bindVariableService.setInt(1, 1);
            assertQuery("SELECT a.k, b.k FROM a_unmatched a RIGHT JOIN b ON a.k = b.k WHERE a.k = $2 AND a.x < (1 + $1)")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanContaining("Conditional Filter")
                    .withBatchPlanContaining("Conditional Filter")
                    .returns("k\tk1\n");
            bindVariableService.setInt(1, Numbers.INT_NULL);
            assertThrowsImplicitCast("SELECT a.k, b.k FROM a_unmatched a RIGHT JOIN b ON a.k = b.k WHERE a.k = $2 AND a.x < (1 + $1)");

            // SqlCodeGenerator.conjoin() path (compileAndPruneDirectScanFilter splits AND)
            bindVariableService.clear();
            bindVariableService.setStr(0, "not_a_number");
            assertQuery("SELECT sub.k, b.k FROM (SELECT * FROM a_unmatched WHERE k = 1 AND (1 + $1) > 0) sub RIGHT JOIN b ON sub.k = b.k WHERE sub.x = 10")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("k\tk1\n");

            // Safe controls still downgrade to Hash Join Light unconditionally (no Conditional Filter)
            bindVariableService.clear();
            bindVariableService.setStr(0, "not_a_number");
            assertQuery("SELECT a.k, b.k FROM a_empty a RIGHT JOIN b ON a.k = b.k WHERE a.s < $1")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanContaining("Hash Join Light")
                    .withPlanNotContaining("Conditional Filter")
                    .withBatchPlanContaining("Hash Join")
                    .withBatchPlanNotContaining("Hash Right Join", "Conditional Filter")
                    .returns("k\tk1\n");
            bindVariableService.clear();
            bindVariableService.setInt(0, 100);
            assertQuery("SELECT a.k, b.k FROM a_empty a RIGHT JOIN b ON a.k = b.k WHERE a.x < $1")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanContaining("Hash Join Light")
                    .withPlanNotContaining("Conditional Filter")
                    .withBatchPlanContaining("Hash Join")
                    .withBatchPlanNotContaining("Hash Right Join", "Conditional Filter")
                    .returns("k\tk1\n");
            assertQuery("SELECT a.k, b.k FROM a_empty a RIGHT JOIN b ON a.k = b.k WHERE a.x < a.s")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanContaining("Hash Join Light")
                    .withPlanNotContaining("Conditional Filter")
                    .withBatchPlanContaining("Hash Join")
                    .withBatchPlanNotContaining("Hash Right Join", "Conditional Filter")
                    .returns("k\tk1\n");
        });
    }

    @Test
    public void testUnstableConjunctNotCopiedNextToNullRejecting() throws Exception {
        // c = 1 rejects the NULL row, so the RIGHT JOIN runs as its INNER JOIN spelling does, which filters
        // the t0 scan by both conjuncts; rnd_int() changes per call, so its conjunct gets no copy
        assertMemoryLeak(() -> {
            createTables();
            assertRunsOnceAsInnerJoin(" WHERE t0.c = 1 AND t0.k < rnd_int(0, 2, 0)", "rnd_int(");
            final String belowJoins = plansBelowJoins("SELECT count(*) " + Y_JOINS + " WHERE t0.c = 1 AND t0.k < rnd_int(0, 2, 0)");
            if (isBatchEngine()) {
                Assert.assertTrue(belowJoins, belowJoins.contains("filter: t0.c = 1"));
                Assert.assertTrue(belowJoins, belowJoins.contains("filter: t0.k < rnd_int(0, 2, 0)"));
            } else {
                Assert.assertTrue(belowJoins, belowJoins.contains("filter: (c=1 and k<rnd_int(0,2,0))\n"));
            }
        });
    }

    @Test
    public void testUnstableConjunctRunsBeforeFallibleOnes() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE l (id INT, s STRING, v INT)");
            execute("INSERT INTO l VALUES (1, '200', 1), (2, 'bad', 1), (3, NULL, 1), (4, '300', 0)");
            execute("CREATE TABLE r (id INT)");
            execute("INSERT INTO r VALUES (1), (2), (3), (4), (9)");
            final String expected = """
                    id\ts
                    1\t200
                    """;
            final String[] joins = {"l RIGHT JOIN r ON l.id = r.id", "r LEFT JOIN l ON l.id = r.id", "l FULL JOIN r ON l.id = r.id"};
            // each is true for l 1 and for l 4 alone, and a row of 'bad' fails s > 100
            final String[] unstableFilters = {"(l.id IN (1, 4) OR rnd_int(1, 2, 0) = 99)", "(l.id IN (1, 4) OR systimestamp() < 0)", "(l.id IN (1, 4) OR r.id = rnd_int(100, 200, 0))"};
            for (String join : joins) {
                for (String unstable : unstableFilters) {
                    final String[] queries = {
                            "SELECT id, s FROM (SELECT l.id, l.s, l.v FROM " + join + " WHERE " + unstable + ") WHERE s > 100 AND v = 1",
                            "SELECT l.id, l.s FROM " + join + " WHERE " + unstable + " AND l.s > 100 AND l.v = 1",
                    };
                    for (String sql : queries) {
                        assertQuery(sql).noLeakCheck().noRandomAccess().returns(expected);
                        // v = 1 fails on no value, so it still filters the scan
                        assertQuery(sql).noLeakCheck()
                                .withBatchPlanContaining("filter: l.v = 1")
                                .assertsPlanContaining("v=1");
                        assertQuery(sql).noLeakCheck()
                                .withBatchPlanMatching("(?s)\\|\\*\\s+\\d+ \\|[^\\n]*Table Scan\\s*\\| l\\s*\\|")
                                .assertsPlanNotContaining("l.v=1");
                    }
                }
            }
        });
    }

    @Test
    public void testView() throws Exception {
        assertMemoryLeak(() -> {
            createTables();
            execute("CREATE VIEW v AS (SELECT t0.c, t0.ts, t2.k k2 " + X_JOINS + ")");
            assertQuery("SELECT count(*) FROM v WHERE ts IN '2024-01-05'")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withPlanContaining("Interval forward scan on: t0")
                    .withBatchPlanContaining("Interval Scan | t0")
                    .returns("count\n6\n");
        });
    }

    @Test
    public void testWalTableAndNonPartitionedTable() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t0 (c INT, k INT, s SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            insertT0Rows();
            drainWalQueue();
            createJoinedTables();
            assertIntervalScanCount("SELECT count(*) " + X_JOINS + " WHERE t0.ts IN '2024-01-05'", 6);
            execute("CREATE TABLE np (c INT, k INT)");
            execute("INSERT INTO np VALUES (1, 0), (2, 1), (NULL, 2), (1, 3)");
            assertScanFilteredCount("SELECT count(*) FROM np t0 CROSS JOIN t1 RIGHT JOIN t2 ON t2.k = t0.k WHERE t0.c = 1", 3, true);
        });
    }

    private static void appendBalancedOr(StringBuilder sb, int lo, int hi) {
        if (hi - lo == 1) {
            sb.append("wa.c").append(lo).append(" = 1");
            return;
        }
        final int mid = (lo + hi) >>> 1;
        sb.append('(');
        appendBalancedOr(sb, lo, mid);
        sb.append(" OR ");
        appendBalancedOr(sb, mid, hi);
        sb.append(')');
    }

    private static void appendBalancedSum(StringBuilder sb, String prefix, int lo, int hi) {
        if (hi - lo == 1) {
            sb.append(prefix).append(lo);
            return;
        }
        final int mid = (lo + hi) >>> 1;
        sb.append('(');
        appendBalancedSum(sb, prefix, lo, mid);
        sb.append(" + ");
        appendBalancedSum(sb, prefix, mid, hi);
        sb.append(')');
    }

    private static void appendWideBRow(StringBuilder sb, int id, int k, int cols, int val, boolean nullFirst, String ts) {
        sb.append('(').append(id).append(", ").append(k);
        for (int i = 0; i < cols; i++) {
            sb.append(", ");
            if (i == 0 && nullFirst) {
                sb.append("null");
            } else {
                sb.append(val);
            }
        }
        sb.append(", '").append(ts).append("')");
    }

    private static void appendWideRow(StringBuilder sb, int id, int cols, int val, boolean nullFirst, String ts) {
        sb.append('(').append(id);
        for (int i = 0; i < cols; i++) {
            sb.append(", ");
            if (i == 0 && nullFirst) {
                sb.append("null");
            } else {
                sb.append(val);
            }
        }
        sb.append(", '").append(ts).append("')");
    }

    private static String buildBalancedSum(String prefix, int lo, int hi) {
        final StringBuilder sb = new StringBuilder();
        appendBalancedSum(sb, prefix, lo, hi);
        return sb.toString();
    }

    private static String buildLeftOrQuery(int depth, boolean nonRejecting) {
        final StringBuilder sb = new StringBuilder(
                "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.id WHERE "
        );
        if (nonRejecting) {
            sb.append("a.x IS NULL OR ");
        }
        for (int i = 1; i <= depth; i++) {
            if (i > 1) {
                sb.append(" OR ");
            }
            sb.append("a.x = ").append(i);
        }
        return sb.toString();
    }

    private static String buildRightDeepConstOrQuery(int depth, boolean nonRejecting) {
        final StringBuilder sb = new StringBuilder(
                "SELECT a.id, b.k FROM a RIGHT JOIN b ON a.id = b.id WHERE "
        );
        for (int i = 0; i < depth; i++) {
            sb.append("1 = 2 OR (");
        }
        sb.append(nonRejecting ? "a.x IS NULL" : "a.x = 10");
        for (int i = 0; i < depth; i++) {
            sb.append(")");
        }
        return sb.toString();
    }

    private static String buildWideBalancedArithQuery(String joinType, String prefix, int cols, String cmpSuffix) {
        return "SELECT wa.id, wb.k FROM wa " + joinType + " JOIN wb ON wa.id = wb.id WHERE "
                + buildBalancedSum(prefix, 0, cols) + " " + cmpSuffix;
    }

    private static String buildWideBalancedOrQuery(int cols) {
        final StringBuilder sb = new StringBuilder("SELECT wa.id, wb.k FROM wa RIGHT JOIN wb ON wa.id = wb.id WHERE ");
        appendBalancedOr(sb, 0, cols);
        return sb.toString();
    }

    private static String buildWideFlatOrQuery(int cols) {
        final StringBuilder sb = new StringBuilder("SELECT wa.id, wb.k FROM wa RIGHT JOIN wb ON wa.id = wb.id WHERE ");
        for (int i = 0; i < cols; i++) {
            if (i > 0) {
                sb.append(" OR ");
            }
            sb.append("wa.c").append(i).append(" = 1");
        }
        return sb.toString();
    }

    private void assertBindQuery(String sql, BindVarTuple... tuples) throws Exception {
        final ObjList<BindVarTuple> list = new ObjList<>(tuples.length);
        for (BindVarTuple tuple : tuples) {
            list.add(tuple);
        }
        assertQuery(sql)
                .noLeakCheck()
                .noRandomAccess()
                .assertBinds(list);
    }

    private static void assertCompileFailsContaining(CharSequence sql, String message) {
        try (RecordCursorFactory ignored = select(sql)) {
            Assert.fail("compiled: " + sql.subSequence(0, Math.min(sql.length(), 120)));
        } catch (SqlException e) {
            TestUtils.assertContains(e.getFlyweightMessage(), message);
        }
    }

    private void createBaseTables() throws Exception {
        execute("CREATE TABLE a (id INT, x INT, y INT, s VARCHAR, flag BOOLEAN, by BYTE, sh SHORT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
        execute("CREATE TABLE b (id INT, k INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
        execute("""
                INSERT INTO a VALUES
                (1, 10, 20, 'alpha', true, 1, 1, '2024-01-01T00:00:00.000000Z'),
                (2, null, 20, 'beta', true, 2, 2, '2024-01-01T01:00:00.000000Z')
                """);
        execute("""
                INSERT INTO b VALUES
                (1, 10, '2024-01-01T00:00:00.000000Z'),
                (3, 20, '2024-01-01T01:00:00.000000Z')
                """);
    }

    private String planOf(String sql) throws Exception {
        sink.clear();
        printSql("EXPLAIN " + sql);
        return sink.toString();
    }

    private void assertBindCounts(String sql, boolean isScanFiltered, BindVarTuple... cases) throws Exception {
        assertBindCounts(sql, isScanFiltered ? ScanFilterMode.UNCONDITIONAL : ScanFilterMode.NONE, cases);
    }

    private void assertBindCounts(String sql, ScanFilterMode scanFilterMode, BindVarTuple... cases) throws Exception {
        final ObjList<BindVarTuple> list = cases(cases);
        bindVariableService.clear();
        cases[0].getBinds().assignBindVariables(bindVariableService);
        assertScanFiltered(sql, scanFilterMode);
        assertQuery(sql)
                .noLeakCheck()
                .noRandomAccess()
                .expectSize()
                .assertBinds(list);
    }

    private void assertConditionalBindCounts(String sql, BindVarTuple... cases) throws Exception {
        assertBindCounts(sql, ScanFilterMode.CONDITIONAL, cases);
    }

    // Per type, t0 holds a value row (k 0) and a NULL row (k 1) in the column, which the predicates write as x.
    // Over shape Y, each matches three times, and t2 rows 2 and 9 add two NULL-extended rows, which hold the
    // same NULL as the NULL row: false for BOOLEAN and 0 for BYTE and SHORT, which have no NULL. A predicate
    // that keeps the value row and rejects NULL counts 3 and filters the scan; one true on NULL counts 5 more
    // and does not.
    private void assertColumnTypes(String column) throws Exception {
        assertTypeCases(column, "INT", "1",
                typeCase("x = 1", true, false),
                typeCase("x != 1", false, true),
                typeCase("x BETWEEN 0 AND 2", true, false),
                typeCase("x IN (1, 2)", true, false),
                typeCase("x::string = '1'", true, false),
                typeCase("x > $1", true, false, s -> s.setInt(0, 0))
        );
        assertTypeCases(column, "LONG", "1",
                typeCase("x = 1", true, false),
                typeCase("x IN (1, 2)", true, false),
                typeCase("x > $1", true, false, s -> s.setLong(0, 0))
        );
        for (String symbolType : new String[]{"SYMBOL", "SYMBOL INDEX"}) {
            assertTypeCases(column, symbolType, "'a'",
                    typeCase("x = 'a'", true, false),
                    typeCase("x != 'a'", false, true),
                    typeCase("x IN ('a', 'b')", true, false),
                    typeCase("x NOT IN ('a')", false, true),
                    typeCase("x ~ 'a'", true, false),
                    typeCase("x LIKE 'a%'", true, false),
                    typeCase("x ILIKE 'A%'", true, false),
                    typeCase("x::string = 'a'", true, false),
                    typeCase("length(x) = 1", true, false),
                    typeCase("x IS NULL", false, true),
                    typeCase("x > $1", true, false, s -> s.setStr(0, ""))
            );
        }
        for (String stringType : new String[]{"VARCHAR", "STRING"}) {
            assertTypeCases(column, stringType, "'a'",
                    typeCase("x = 'a'", true, false),
                    typeCase("x IN ('a', 'b')", true, false),
                    typeCase("x ~ 'a'", true, false),
                    typeCase("x LIKE 'a%'", true, false),
                    typeCase("x ILIKE 'A%'", true, false),
                    typeCase("length(x) = 1", true, false),
                    typeCase("coalesce(x, 'a') = 'a'", true, true),
                    typeCase("x > $1", true, false, s -> s.setStr(0, ""))
            );
        }
        assertTypeCases(column, "CHAR", "'a'",
                typeCase("x = 'a'", true, false),
                typeCase("x != 'a'", false, true),
                typeCase("x < 'z'", true, false),
                typeCase("x > $1", true, false, s -> s.setChar(0, '0'))
        );
        for (String timestampType : new String[]{"TIMESTAMP", "TIMESTAMP_NS"}) {
            final boolean isNano = "TIMESTAMP_NS".equals(timestampType);
            assertTypeCases(column, timestampType, "'2024-01-05T01:00:00.000000Z'",
                    typeCase("x = '2024-01-05T01:00:00.000000Z'", true, false),
                    typeCase("x IN '2024-01-05'", true, false),
                    typeCase("x BETWEEN '2024-01-05' AND '2024-01-06'", true, false),
                    // a typed bind and a STRING bind, which the comparison parses as the cursor opens, alike
                    typeCase("x > $1", true, false, s -> {
                        if (isNano) {
                            s.setTimestampNano(0, 1_704_067_200_000_000_000L);
                        } else {
                            s.setTimestamp(0, 1_704_067_200_000_000L);
                        }
                    }),
                    typeCase("x > $1", true, false, s -> s.setStr(0, "2024-01-01"))
            );
        }
        assertTypeCases(column, "DATE", "'2024-01-05T01:00:00.000Z'",
                typeCase("x = '2024-01-05T01:00:00.000Z'", true, false),
                typeCase("x > $1", true, false, s -> s.setDate(0, 1_704_067_200_000L)),
                typeCase("x > $1", true, false, s -> s.setStr(0, "2024-01-01"))
        );
        for (String decimalType : new String[]{"DECIMAL(18, 2)", "DECIMAL(38, 10)"}) {
            assertTypeCases(column, decimalType, "1.25m",
                    typeCase("x = 1.25m", true, false),
                    typeCase("x > 1m", true, false),
                    typeCase("x > $1", true, false, s -> s.setInt(0, 1))
            );
        }
        assertTypeCases(column, "DOUBLE", "1.5",
                typeCase("x = 1.5", true, false),
                typeCase("x = 'NaN'", false, true),
                typeCase("x > $1", true, false, s -> s.setDouble(0, 0))
        );
        assertTypeCases(column, "FLOAT", "1.5",
                typeCase("x = 1.5", true, false),
                typeCase("x > $1", true, false, s -> s.setFloat(0, 0))
        );
        assertTypeCases(column, "UUID", "'11111111-1111-1111-1111-111111111111'",
                typeCase("x = '11111111-1111-1111-1111-111111111111'", true, false),
                typeCase("x != '11111111-1111-1111-1111-111111111111'", false, true)
        );
        assertTypeCases(column, "IPv4", "'1.2.3.4'",
                typeCase("x = '1.2.3.4'", true, false),
                typeCase("x <<= '1.2.3.0/24'", true, false),
                new TypeCase("x > $1", true, false, ScanFilterMode.CONDITIONAL, s -> s.setStr(0, "0.0.0.1"))
        );
        assertTypeCases(column, "LONG256", "'0x01'",
                typeCase("x = '0x01'", true, false),
                typeCase("x != '0x01'", false, true)
        );
        assertTypeCases(column, "GEOHASH(5c)", "#u33d8",
                typeCase("x = #u33d8", true, false),
                typeCase("x WITHIN (#u33)", true, false)
        );
        // the join reads x[1] unqualified: t0.x[1] fails with "Invalid column: t0.x", as it does
        // without the join
        assertTypeCases(column, "DOUBLE[]", "ARRAY[1.0, 2.0]",
                typeCase("x[1] = 1.0", true, false)
        );
        // BOOLEAN, BYTE and SHORT have no NULL: their NULL row holds false or 0
        assertTypeCases(column, "BOOLEAN", "true",
                typeCase("x = true", true, false),
                typeCase("x = false", false, true)
        );
        for (String shortType : new String[]{"BYTE", "SHORT"}) {
            assertTypeCases(column, shortType, "1",
                    typeCase("x = 1", true, false),
                    typeCase("x = 0", false, true),
                    typeCase("x::int BETWEEN 1 AND 2", true, false),
                    // false on the NULL row for a value of 0, but true for a value of -1: runtime-guarded
                    new TypeCase("x > $1", true, false, ScanFilterMode.CONDITIONAL, s -> s.setInt(0, 0))
            );
        }
    }

    private void assertCount(String sql, int expectedCount) throws Exception {
        assertQuery(sql)
                .noLeakCheck()
                .noRandomAccess()
                .expectSize()
                .returns("count\n" + expectedCount + "\n");
    }

    private void assertIntervalScanCount(String sql, int expectedCount) throws Exception {
        assertQuery(sql)
                .noLeakCheck()
                .noRandomAccess()
                .expectSize()
                .withPlanContaining("Interval forward scan on: t0")
                .withBatchPlanContaining("Interval Scan | t0")
                .returns("count\n" + expectedCount + "\n");
    }

    private void assertLatestOnFilteredAfterLatestBy(String sql, int expectedCount) throws Exception {
        assertCount(sql, expectedCount);
        assertFilteredAfterLatestOn(sql);
    }

    // c = 1 filters the rows that LATEST ON picks from t0, not the rows below it: the INNER JOIN spelling, which
    // filters below LATEST ON, picks other rows, so the reduced join keeps the filter above it
    private static void assertFilteredAfterLatestOn(String sql) throws SqlException {
        sink.clear();
        printSql("EXPLAIN " + sql);
        final String plan = sink.toString();
        final String[] lines = plan.split("\n");
        if (isBatchEngine()) {
            for (int i = 0; i + 2 < lines.length; i++) {
                if (lines[i].contains("Filter") && lines[i].startsWith("|")) {
                    final String[] fCols = lines[i].split("\\|");
                    final String fId = fCols[1].replace("*", "").trim();
                    final boolean isC1Filter = plan.contains(" " + fId + " - filter: t0.c = 1")
                            || plan.contains(" " + fId + " - filter: c = 1");
                    if (isC1Filter) {
                        Assert.assertTrue(sql + '\n' + plan, lines[i + 1].contains("Latest By"));
                        Assert.assertTrue(sql + '\n' + plan, lines[i + 2].contains("Table Scan") && lines[i + 2].contains("| t0"));
                        final String scanId = lines[i + 2].split("\\|")[1].replace("*", "").trim();
                        Assert.assertTrue(sql + '\n' + plan, plan.contains(" " + scanId + " - order: ts desc"));
                        Assert.assertFalse(sql + '\n' + plan, lines[i + 2].startsWith("|*"));
                        return;
                    }
                }
            }
            Assert.fail(sql + '\n' + plan);
        }
        for (int i = 0; i + 2 < lines.length; i++) {
            if (lines[i].trim().equals("Filter filter: c=1")) {
                final int indent = indent(lines[i]);
                Assert.assertEquals(sql, indent + 4, indent(lines[i + 1]));
                Assert.assertEquals(sql, "LatestByDeferredListValuesFiltered", lines[i + 1].trim());
                Assert.assertEquals(sql, "Frame backward scan on: t0", lines[i + 2].trim());
                return;
            }
        }
        Assert.fail(sql + '\n' + sink);
    }

    // The scan of a table before the RIGHT/FULL join carries a filter when a plan below the joins filters or
    // narrows to intervals
    private static void assertScanFiltered(String sql, boolean isScanFiltered) throws SqlException {
        assertScanFiltered(sql, isScanFiltered ? ScanFilterMode.UNCONDITIONAL : ScanFilterMode.NONE);
    }

    private static void assertScanFiltered(String sql, ScanFilterMode mode) throws SqlException {
        final String belowJoins = plansBelowJoins(sql);
        final boolean hasConditional = isConditional(belowJoins);
        final boolean hasFilterOrInterval = belowJoins.contains("ilter") || belowJoins.contains("Interval");
        switch (mode) {
            case NONE -> Assert.assertFalse(sql + '\n' + belowJoins, hasFilterOrInterval);
            case UNCONDITIONAL -> {
                Assert.assertTrue(sql + '\n' + belowJoins, hasFilterOrInterval);
                Assert.assertFalse(sql + '\n' + belowJoins, hasConditional);
            }
            case CONDITIONAL -> Assert.assertTrue(sql + '\n' + belowJoins, hasConditional);
        }
    }

    // The query over Y_JOINS with the WHERE clause runs as its INNER JOIN spelling does, which evaluates the call once
    private void assertRunsOnceAsInnerJoin(String where, String call) throws Exception {
        final String sql = "SELECT count(*) " + Y_JOINS + where;
        final String innerSql = "SELECT count(*) " + Y_JOINS.replace("RIGHT JOIN", "JOIN") + where;
        assertQuery(sql).noLeakCheck().withBatchPlanOf(innerSql).assertsPlanOf(innerSql);
        sink.clear();
        printSql("EXPLAIN " + sql);
        final String plan = sink.toString();
        final int first = plan.indexOf(call);
        Assert.assertTrue(plan, first > -1 && first == plan.lastIndexOf(call));
    }

    private void assertScanFilteredCount(String sql, int expectedCount, boolean isScanFiltered) throws Exception {
        assertCount(sql, expectedCount);
        assertScanFiltered(sql, isScanFiltered);
    }

    private void assertSubQueryForms(String predicate, boolean isScanFiltered, String expected) throws Exception {
        assertSubQueryForms(predicate, isScanFiltered ? ScanFilterMode.UNCONDITIONAL : ScanFilterMode.NONE, expected);
    }

    // Asserts the rows of s RIGHT JOIN r and s FULL JOIN r that the predicate on the column of s that reads b.v
    // keeps, and whether the scan of b is filtered, for each way to write s
    private void assertSubQueryForms(String predicate, ScanFilterMode scanFilterMode, String expected) throws Exception {
        // {WITH clause, s, the name of the column of s that reads b.v}
        final String[][] forms = {
                {"", "(SELECT b.v, b.k FROM a JOIN b ON a.id = b.id) s", "v"},
                {"WITH s AS (SELECT b.v, b.k FROM a JOIN b ON a.id = b.id) ", "s", "v"},
                {"", "sv s", "v"},
                // SELECT * names b.v v1, as a.v comes first
                {"", "(SELECT * FROM a JOIN b ON a.id = b.id) s", "v1"},
                {"", "(SELECT b.v x, b.k FROM a JOIN b ON a.id = b.id) s", "x"},
                // the prefix in upper case, and quoted
                {"", "(SELECT B.v, B.k FROM a JOIN b ON a.id = B.id) s", "v"},
                {"", "(SELECT \"b\".v, \"b\".k FROM a JOIN b ON a.id = \"b\".id) s", "v"},
                {"", "(SELECT b.v, b.k FROM a JOIN b ON a.id = b.id JOIN r r2 ON r2.k = b.k) s", "v"},
                // b a sub-query and a union, whose columns give the type
                {"", "(SELECT b.v, b.k FROM a JOIN (SELECT id, v, k FROM b) b ON a.id = b.id) s", "v"},
                {"", "(SELECT b.v, b.k FROM a JOIN (SELECT id, v, k FROM b UNION ALL SELECT id, v, k FROM b0) b ON a.id = b.id) s", "v"},
                // s a union whose first branch is the join
                {"", "(SELECT b.v, b.k FROM a JOIN b ON a.id = b.id UNION ALL SELECT v, k FROM b0) s", "v"}
        };
        for (String join : new String[]{"RIGHT", "FULL"}) {
            for (String[] form : forms) {
                final String column = form[2];
                assertSubQueryRows(
                        form[0] + "SELECT s." + column + ", s.k, r.k FROM " + form[1] + ' ' + join + " JOIN r ON s.k = r.k WHERE s."
                                + predicate.formatted(column) + " ORDER BY r.k",
                        scanFilterMode,
                        expected.formatted(column)
                );
            }
        }
    }

    private void assertSubQueryRows(String sql, boolean isScanFiltered, String expected) throws Exception {
        assertSubQueryRows(sql, isScanFiltered ? ScanFilterMode.UNCONDITIONAL : ScanFilterMode.NONE, expected);
    }

    private void assertSubQueryRows(String sql, ScanFilterMode scanFilterMode, String expected) throws Exception {
        assertQuery(sql)
                .noLeakCheck()
                .returns(expected);
        final String belowJoin = planBelowOuterJoin(sql);
        switch (scanFilterMode) {
            case NONE -> Assert.assertFalse(sql + '\n' + belowJoin, belowJoin.contains("ilter"));
            case UNCONDITIONAL -> {
                Assert.assertTrue(sql + '\n' + belowJoin, belowJoin.contains("ilter"));
                Assert.assertFalse(sql + '\n' + belowJoin, isConditional(belowJoin));
            }
            case CONDITIONAL -> Assert.assertTrue(sql + '\n' + belowJoin, isConditional(belowJoin));
        }
    }

    private void assertThrowsImplicitCast(String sql) throws SqlException {
        try (RecordCursorFactory factory = select(sql); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
            while (cursor.hasNext()) {
                // force evaluation
            }
            Assert.fail("Expected ImplicitCastException for: " + sql);
        } catch (ImplicitCastException expected) {
            // expected
        }
    }

    // t0 holds the column of the type under the given name, which the predicates of the cases write as x
    private void assertTypeCases(String column, String type, String value, TypeCase... typeCases) throws Exception {
        execute("DROP TABLE IF EXISTS t0");
        execute("CREATE TABLE t0 (" + column + ' ' + type + ", k INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
        execute("INSERT INTO t0 VALUES (" + value + ", 0, '2024-01-05T01:00:00.000000Z'), (NULL, 1, '2024-01-05T02:00:00.000000Z')");
        execute("DROP TABLE IF EXISTS t1");
        execute("DROP TABLE IF EXISTS t2");
        createJoinedTables();
        for (TypeCase typeCase : typeCases) {
            final String description = column + ' ' + type + ": " + typeCase.predicate;
            // the plain WHERE confirms the hand-derived truth on the value and the NULL row
            final int plainCount = (typeCase.isValueKept ? 1 : 0) + (typeCase.isNullKept ? 1 : 0);
            final int joinCount = (typeCase.isValueKept ? 3 : 0) + (typeCase.isNullKept ? 5 : 0);
            final String plainSql = "SELECT count(*) FROM t0 WHERE " + typeCase.predicate.replaceAll("\\bx\\b", Matcher.quoteReplacement(column));
            // the join qualifies the column, but not before [, see the DOUBLE[] case
            final String joinSql = "SELECT count(*) " + Y_JOINS + " WHERE " + typeCase.predicate
                    .replaceAll("\\bx\\b(?!\\[)", Matcher.quoteReplacement("t0." + column))
                    .replaceAll("\\bx\\b(?=\\[)", Matcher.quoteReplacement(column));
            try {
                bindVariableService.clear();
                typeCase.binds.assignBindVariables(bindVariableService);
                assertQuery(plainSql)
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .assertBinds(cases(BindVarTuple.ok(description, "count\n" + plainCount + "\n", typeCase.binds)));
                assertBindCounts(joinSql, typeCase.scanFilterMode, BindVarTuple.ok(description, "count\n" + joinCount + "\n", typeCase.binds));
            } catch (AssertionError | SqlException e) {
                throw new AssertionError(description + ": " + e.getMessage(), e);
            }
        }
    }

    private static BindVarTuple bindStrings(String first, String second, String expected) {
        return BindVarTuple.ok(first + ", " + second, expected, s -> {
            s.setStr(0, first);
            s.setStr(1, second);
        });
    }

    private static ObjList<BindVarTuple> cases(BindVarTuple... cases) {
        final ObjList<BindVarTuple> list = new ObjList<>(cases.length);
        for (BindVarTuple c : cases) {
            list.add(c);
        }
        return list;
    }

    private static void createJoinedTables() throws SqlException {
        execute("CREATE TABLE t1 (k INT)");
        execute("INSERT INTO t1 VALUES (0), (1), (5)");
        execute("CREATE TABLE t2 (k INT)");
        execute("INSERT INTO t2 VALUES (0), (1), (2), (9)");
    }

    private static void createLatestOnTables() throws SqlException {
        // the two a rows: the older one passes c = 1, the newer one fails it
        execute("CREATE TABLE t0 (c INT, k SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
        execute("INSERT INTO t0 VALUES (1, 'a', '2024-01-05T01:00:00.000000Z'), (2, 'a', '2024-01-05T02:00:00.000000Z'),"
                + " (1, 'b', '2024-01-05T03:00:00.000000Z')");
        execute("CREATE TABLE t1 (k INT)");
        execute("INSERT INTO t1 VALUES (0), (1)");
        execute("CREATE TABLE t2 (k INT)");
        execute("INSERT INTO t2 VALUES (0), (1), (2)");
    }

    // t3 rows 1 and 2 match r1 and r2 on t0.c, and both NULL keys match every row whose t0.c is NULL
    private static void createNullKeyTable() throws SqlException {
        execute("CREATE TABLE t3 (k INT)");
        execute("INSERT INTO t3 VALUES (1), (2), (NULL), (NULL)");
    }

    // a, the first table of the join in s, holds v as INT, which has NULL, u as SHORT, which has not, and no
    // w. b, the second, holds v of the type, high in the row that r 1 matches and low in the row that r 2
    // matches, and u and w as INT. b0 is an empty table of the columns of b.
    private static void createSubQueryJoinTables(String type, String high, String low) throws SqlException {
        execute("DROP VIEW IF EXISTS sv");
        execute("DROP TABLE IF EXISTS a");
        execute("DROP TABLE IF EXISTS b");
        execute("DROP TABLE IF EXISTS b0");
        execute("DROP TABLE IF EXISTS r");
        execute("CREATE TABLE a (id INT, v INT, u SHORT)");
        execute("INSERT INTO a VALUES (1, 100, 7), (2, 200, 8)");
        execute("CREATE TABLE b (id INT, v " + type + ", u INT, w INT, k INT)");
        execute("INSERT INTO b VALUES (1, " + high + ", 10, 10, 1), (2, " + low + ", 3, 3, 2)");
        execute("CREATE TABLE b0 (id INT, v " + type + ", u INT, w INT, k INT)");
        execute("CREATE TABLE r (k INT)");
        execute("INSERT INTO r VALUES (1), (2), (9)");
        execute("CREATE VIEW sv AS (SELECT b.v, b.k FROM a JOIN b ON a.id = b.id)");
    }

    private static void createTables() throws SqlException {
        execute("CREATE TABLE t0 (c INT, k INT, s SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
        insertT0Rows();
        createJoinedTables();
    }

    private static int indent(String line) {
        int indent = 0;
        while (indent < line.length() && line.charAt(indent) == ' ') {
            indent++;
        }
        return indent;
    }

    private static void insertT0Rows() throws SqlException {
        execute("""
                INSERT INTO t0 VALUES
                (1, 0, 'a', '2024-01-05T01:00:00.000000Z'),
                (2, 1, 'b', '2024-01-05T02:00:00.000000Z'),
                (NULL, 2, NULL, '2024-01-05T03:00:00.000000Z'),
                (1, 3, 'a', '2024-01-06T01:00:00.000000Z')
                """);
    }

    // A filter over the scan of a table picks between two plans of the scan; one over a sub-query picks whether it
    // filters
    private static boolean isConditional(String belowJoins) {
        return belowJoins.contains("Conditional Filter")
                || belowJoins.contains(" unless ")
                || belowJoins.contains("guarded_filter(");
    }

    // The kinds of the outer joins of the plan, from the top
    private static String outerJoinsOf(String sql) throws SqlException {
        sink.clear();
        printSql("EXPLAIN " + sql);
        final StringBuilder joins = new StringBuilder();
        final Matcher matcher = OUTER_JOIN.matcher(sink);
        while (matcher.find()) {
            joins.append(joins.isEmpty() ? "" : ",").append(matcher.group(1) != null ? matcher.group(1) : "Cross");
        }
        return joins.toString();
    }

    private static int batchOpDepth(String opCell) {
        for (int i = 0; i < opCell.length(); i++) {
            final char c = opCell.charAt(i);
            if ((c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z')) {
                return i;
            }
        }
        return opCell.length();
    }

    private static String collectBatchDetails(String[] lines, CharSequenceHashSet ids) {
        final StringBuilder details = new StringBuilder();
        String currentId = null;
        for (String line : lines) {
            if (line.startsWith("|") || line.startsWith("-") || line.equals("QUERY PLAN")) {
                currentId = null;
                continue;
            }
            final String trimmed = line.trim();
            final int dash = trimmed.indexOf(" - ");
            if (dash > 0 && Character.isDigit(trimmed.charAt(0))) {
                currentId = trimmed.substring(0, dash).trim();
                if (ids.contains(currentId)) {
                    details.append(trimmed).append('\n');
                }
            } else if (currentId != null && ids.contains(currentId) && !trimmed.isEmpty() && !trimmed.equals("Note")) {
                details.append(trimmed).append('\n');
            } else if (trimmed.isEmpty() || trimmed.equals("Note")) {
                currentId = null;
            }
        }
        return details.toString();
    }

    // The plan from the RIGHT or FULL join (which the optimiser may reduce to INNER or LEFT) down,
    // which holds the scans of the tables of s and of r.
    private static String planBelowOuterJoin(String sql) throws SqlException {
        sink.clear();
        printSql("EXPLAIN " + sql);
        final String plan = sink.toString();
        if (isBatchEngine()) {
            final String[] lines = plan.split("\n");
            String joinId = null;
            for (String line : lines) {
                final String trimmed = line.trim();
                if (trimmed.contains("condition: s.k = r.k") || trimmed.contains("condition: r.k = s.k")) {
                    final int dash = trimmed.indexOf(" - ");
                    if (dash > 0) {
                        joinId = trimmed.substring(0, dash).trim();
                        break;
                    }
                }
            }
            Assert.assertNotNull(plan, joinId);
            // Batch EXPLAIN prints table rows with operator ids and indentation depths; extract subtree under the join.
            final StringBuilder sub = new StringBuilder();
            final CharSequenceHashSet ids = new CharSequenceHashSet();
            int joinDepth = -1;
            for (String line : lines) {
                if (!line.startsWith("|") || line.contains("| Operation")) {
                    continue;
                }
                final String[] cols = line.split("\\|");
                if (cols.length < 3) {
                    continue;
                }
                final String id = cols[1].replace("*", "").trim();
                final int depth = batchOpDepth(cols[2]);
                if (joinDepth == -1) {
                    if (id.equals(joinId)) {
                        joinDepth = depth;
                    }
                } else if (depth > joinDepth) {
                    ids.add(id);
                    sub.append(line).append('\n');
                } else {
                    break;
                }
            }
            sub.append(collectBatchDetails(lines, ids));
            return sub.toString();
        }
        final int outerJoin = plan.indexOf("condition: r.k=s.k");
        Assert.assertTrue(plan, outerJoin > 0);
        return plan.substring(outerJoin);
    }

    // The operators of the plan that read one table each, which are the inputs of its joins: the joins, what is
    // above them and the filter that empties t0 when t1 has no rows are left out
    private static String plansBelowJoins(String sql) throws SqlException {
        sink.clear();
        printSql("EXPLAIN " + sql);
        final String plan = sink.toString();
        final String[] lines = plan.split("\n");
        if (isBatchEngine()) {
            // Batch EXPLAIN lists operators in table format; collect non-join leaf operators below the joins.
            final ObjList<String> rows = new ObjList<>();
            final ObjList<String> rowIds = new ObjList<>();
            final IntList depths = new IntList();
            boolean hasJoin = false;
            for (String line : lines) {
                if (!line.startsWith("|") || line.contains("| Operation")) {
                    continue;
                }
                final String[] cols = line.split("\\|");
                if (cols.length < 3) {
                    continue;
                }
                final String id = cols[1].replace("*", "").trim();
                if (id.isEmpty() || !Character.isDigit(id.charAt(0))) {
                    continue;
                }
                rows.add(line);
                rowIds.add(id);
                depths.add(batchOpDepth(cols[2]));
                if (cols[2].contains("Join")) {
                    hasJoin = true;
                }
            }
            Assert.assertTrue(plan, hasJoin);
            final StringBuilder plans = new StringBuilder();
            final CharSequenceHashSet ids = new CharSequenceHashSet();
            for (int i = 0; i < rows.size(); i++) {
                final String row = rows.getQuick(i);
                if (row.contains("Join")) {
                    continue;
                }
                final int d = depths.getQuick(i);
                boolean isAboveJoin = false;
                for (int j = i + 1; j < rows.size() && depths.getQuick(j) > d; j++) {
                    if (rows.getQuick(j).contains("Join")) {
                        isAboveJoin = true;
                        break;
                    }
                }
                if (!isAboveJoin) {
                    ids.add(rowIds.getQuick(i));
                    plans.append(row).append('\n');
                }
            }
            plans.append(collectBatchDetails(lines, ids));
            return plans.toString();
        }
        final StringBuilder plans = new StringBuilder();
        int joinIndent = -1;
        boolean hasJoin = false;
        for (int i = 0; i < lines.length; i++) {
            final int indent = indent(lines[i]);
            if (lines[i].contains("Join")) {
                hasJoin = true;
                joinIndent = indent;
                continue;
            }
            boolean isAboveJoin = false;
            for (int j = i + 1; j < lines.length && indent(lines[j]) > indent && !isAboveJoin; j++) {
                isAboveJoin = lines[j].contains("Join");
            }
            if (!isAboveJoin && indent != joinIndent + 2 && !lines[i].contains("Filter filter: exists(")) {
                plans.append(lines[i].trim()).append('\n');
            }
        }
        Assert.assertTrue(sink.toString(), hasJoin);
        return plans.toString();
    }

    private static TypeCase typeCase(String predicate, boolean isValueKept, boolean isNullKept) {
        return new TypeCase(
                predicate,
                isValueKept,
                isNullKept,
                isNullKept ? ScanFilterMode.NONE : ScanFilterMode.UNCONDITIONAL,
                s -> {
                }
        );
    }

    private static TypeCase typeCase(String predicate, boolean isValueKept, boolean isNullKept, BindVariableTestSetter binds) {
        return new TypeCase(
                predicate,
                isValueKept,
                isNullKept,
                isNullKept ? ScanFilterMode.NONE : ScanFilterMode.UNCONDITIONAL,
                binds
        );
    }

    private enum ScanFilterMode {
        CONDITIONAL,
        NONE,
        UNCONDITIONAL
    }

    private record TypeCase(
            String predicate,
            boolean isValueKept,
            boolean isNullKept,
            ScanFilterMode scanFilterMode,
            BindVariableTestSetter binds
    ) {
    }
}
