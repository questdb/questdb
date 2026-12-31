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
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.SqlJitMode;
import io.questdb.cairo.sql.Function;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.FunctionFactoryDescriptor;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionRequirements;
import io.questdb.griffin.engine.functions.constants.StrConstant;
import io.questdb.griffin.model.ExecutionModel;
import io.questdb.std.IntList;
import io.questdb.std.ObjList;
import io.questdb.std.Rnd;
import io.questdb.std.datetime.microtime.MicrosFormatUtils;
import io.questdb.std.str.Sinkable;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import static io.questdb.test.griffin.QueryVariablesSqlTest.withVariables;

/**
 * {@code x IN ALL}, the IN over the list of every value: it holds for every {@code x}, NULL
 * included. The optimiser folds it out of WHERE clauses and JOIN conditions, and everywhere else
 * it evaluates to TRUE. ALL is the whole list, {@code x IN ALL} or {@code x IN (ALL)}, never a
 * member of one. A variable can hold the list too, {@code DECLARE @x := ALL}, which is what lets a
 * view take ALL for a parameter it otherwise reads a list from.
 * <p>
 * The expectation of a folded filter is the query written without the predicate: it has to plan
 * and return rows exactly as that query does, which both checks the result and that the optimiser
 * left nothing of the predicate in the plan.
 */
public class InAllTest extends AbstractCairoTest {
    private static final String B_DDL = "CREATE TABLE b (s SYMBOL, y INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL";
    private static final String B_ROWS = """
            INSERT INTO b VALUES
                ('a', 10, '2023-12-31T00:00:00.000000Z'),
                ('b', 20, '2024-01-01T12:00:00.000000Z'),
                ('c', 30, '2024-01-02T12:00:00.000000Z')
            """;
    private static final String ORDERS_DDL = """
            CREATE TABLE orders (
                TransactTime TIMESTAMP, BTCSOrderID SYMBOL, ClientID SYMBOL, AccountId SYMBOL, ExDestination SYMBOL,
                BTCSInstrumentID SYMBOL, Side SYMBOL, OrdType SYMBOL, OrdStatus SYMBOL,
                Price DOUBLE, OrderQty DOUBLE, CumQty DOUBLE, LeavesQty DOUBLE
            ) TIMESTAMP(TransactTime) PARTITION BY DAY WAL""";
    // The life of five orders. O1 is the only one with an update before the day the blotter
    // starts from by default, 2024-01-02, see setBlotterClock().
    private static final String ORDERS_ROWS = """
            INSERT INTO orders VALUES
                ('2024-01-01T10:00:00.000000Z', 'O1', 'CL0', 'ACC0', 'EX1', 'INS1', 'BUY', 'LIMIT', 'NEW', 10.0, 100.0, 0.0, 100.0),
                ('2024-01-02T09:00:00.000000Z', 'O1', 'CL0', 'ACC0', 'EX1', 'INS1', 'BUY', 'LIMIT', 'PARTIALLY_FILLED', 10.0, 100.0, 40.0, 60.0),
                ('2024-01-02T09:30:00.000000Z', 'O2', 'CL1', 'ACC1', 'EX2', 'INS2', 'SELL', 'LIMIT', 'NEW', 20.0, 50.0, 0.0, 50.0),
                ('2024-01-02T10:00:00.000000Z', 'O2', 'CL1', 'ACC1', 'EX2', 'INS2', 'SELL', 'LIMIT', 'FILLED', 20.0, 50.0, 50.0, 0.0),
                ('2024-01-02T10:30:00.000000Z', 'O3', 'CL0', 'ACC2', 'EX2', 'INS1', 'BUY', 'MARKET', 'NEW', 11.0, 10.0, 0.0, 10.0),
                ('2024-01-02T11:00:00.000000Z', 'O4', 'CL0', 'ACC0', 'EX1', 'INS2', 'SELL', 'LIMIT', 'NEW', 21.0, 30.0, 0.0, 30.0),
                ('2024-01-02T11:30:00.000000Z', 'O4', 'CL0', 'ACC0', 'EX1', 'INS2', 'SELL', 'LIMIT', 'CANCELED', 21.0, 30.0, 0.0, 30.0),
                ('2024-01-02T11:45:00.000000Z', 'O5', 'CL2', 'ACC3', 'EX3', 'INS3', 'BUY', 'LIMIT', 'NEW', 30.0, 5.0, 0.0, 5.0)
            """;
    private static final String T_DDL = "CREATE TABLE t (s SYMBOL, x INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL";
    private static final String T_ROWS = """
            INSERT INTO t VALUES
                ('a', 1, '2024-01-01T00:00:00.000000Z'),
                ('b', 2, '2024-01-02T00:00:00.000000Z'),
                ('a', 3, '2024-01-03T00:00:00.000000Z'),
                (NULL, NULL, '2024-01-04T00:00:00.000000Z')
            """;

    @Test
    public void testAllAfterInOperandFails() throws Exception {
        assertMemoryLeak(() -> {
            createT();
            // ALL after a complete right operand of IN is no list of that IN. Read as one, it would drop the left
            // operand of the IN, and the filter with it, or, in a sub-query, hand that operand to the IN around it.
            assertQuery("SELECT * FROM t WHERE s IN upper('a') ALL").noLeakCheck().fails(38, "missing operator");
            assertQuery("SELECT * FROM t WHERE s NOT IN upper('a') ALL").noLeakCheck().fails(42, "missing operator");
            assertQuery("SELECT * FROM t WHERE x > 1 AND s IN upper('a') ALL").noLeakCheck().fails(48, "missing operator");
            assertQuery("SELECT s IN upper('a') ALL FROM t").noLeakCheck().fails(23, "missing operator");
            assertQuery("SELECT * FROM t WHERE x IN (SELECT x FROM t WHERE s IN upper('a') ALL)")
                    .noLeakCheck()
                    .fails(66, "missing operator");
            // and a statement that writes changes nothing
            assertQuery("UPDATE t SET x = 0 WHERE s IN upper('a') ALL").noLeakCheck().fails(41, "missing operator");
            assertQuery("ALTER TABLE t DROP PARTITION WHERE ts IN to_timestamp('2024-01-01', 'yyyy-MM-dd') ALL")
                    .noLeakCheck()
                    .fails(82, "missing operator");
            drainWalQueue();
            assertQuery("SELECT * FROM t")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            s\tx\tts
                            a\t1\t2024-01-01T00:00:00.000000Z
                            b\t2\t2024-01-02T00:00:00.000000Z
                            a\t3\t2024-01-03T00:00:00.000000Z
                            \tnull\t2024-01-04T00:00:00.000000Z
                            """);
        });
    }

    @Test
    public void testDeclaredAll() throws Exception {
        assertMemoryLeak(() -> {
            createT();
            final String all = """
                    s\tx\tts
                    a\t1\t2024-01-01T00:00:00.000000Z
                    b\t2\t2024-01-02T00:00:00.000000Z
                    a\t3\t2024-01-03T00:00:00.000000Z
                    \tnull\t2024-01-04T00:00:00.000000Z
                    """;
            // A variable that holds ALL turns the IN that reads it into x IN ALL, whichever way the
            // IN reads it, the keyword in any letter case.
            assertQuery("DECLARE @x := ALL SELECT * FROM t WHERE s IN @x").noLeakCheck().expectSize().timestamp("ts").returns(all);
            assertQuery("DECLARE @x := all SELECT * FROM t WHERE s IN (@x)").noLeakCheck().expectSize().timestamp("ts").returns(all);
            assertQuery("DECLARE @x := /* every value */ All SELECT * FROM t WHERE x IN @x").noLeakCheck().expectSize().timestamp("ts").returns(all);
            // One variable may stand for another.
            assertQuery("DECLARE @x := ALL, @y := @x SELECT * FROM t WHERE s IN @y").noLeakCheck().expectSize().timestamp("ts").returns(all);
            assertQuery("DECLARE @x := ALL SELECT * FROM t WHERE s NOT IN @x").noLeakCheck().expectSize().timestamp("ts").returns("s\tx\tts\n");
            assertQuery("DECLARE @x := ALL SELECT s, s IN @x a, s NOT IN @x b FROM t")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            s\ta\tb
                            a\ttrue\tfalse
                            b\ttrue\tfalse
                            a\ttrue\tfalse
                            \ttrue\tfalse
                            """);
            // A variable that holds a predicate on ALL folds like the predicate written out.
            assertQuery("DECLARE @f := (s IN ALL) SELECT * FROM t WHERE @f AND x > 1")
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns("""
                            s\tx\tts
                            b\t2\t2024-01-02T00:00:00.000000Z
                            a\t3\t2024-01-03T00:00:00.000000Z
                            """);
            // The filter goes, so the plan is that of the query without it.
            assertFoldsTo("SELECT * FROM t", "DECLARE @x := ALL SELECT * FROM t WHERE s IN @x");
            assertFoldsTo("SELECT * FROM t WHERE x > 1", "DECLARE @x := ALL SELECT * FROM t WHERE x > 1 AND s IN (@x)");
            assertFoldsTo("SELECT * FROM t WHERE false", "DECLARE @x := ALL SELECT * FROM t WHERE s NOT IN @x");
            // A DECLARE of a sub-query reads its own ALL.
            assertFoldsTo(
                    "SELECT * FROM (SELECT * FROM t)",
                    "SELECT * FROM (DECLARE @x := ALL SELECT * FROM t WHERE s IN @x)"
            );
        });
    }

    @Test
    public void testDeclaredAllAsQueryVariables() throws Exception {
        assertMemoryLeak(() -> {
            createT();
            // A client can declare ALL outside the statement's text, as the variables of the HTTP
            // endpoints, which the statement reads as a DECLARE block that opens it.
            final String sql = "SELECT * FROM t WHERE s IN @x AND x > 1";
            withVariables("@x := ALL", sql, () -> assertQuery(sql)
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns("""
                            s\tx\tts
                            b\t2\t2024-01-02T00:00:00.000000Z
                            a\t3\t2024-01-03T00:00:00.000000Z
                            """));
            withVariables("@x := ('a',)", sql, () -> assertQuery(sql)
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns("""
                            s\tx\tts
                            a\t3\t2024-01-03T00:00:00.000000Z
                            """));
        });
    }

    @Test
    public void testDeclaredAllMisused() throws Exception {
        assertMemoryLeak(() -> {
            createT();
            // ALL is a list, so anywhere other than the list of an IN it is a mistake, reported at
            // the declaration's ALL.
            assertQuery("DECLARE @x := ALL SELECT @x FROM t").noLeakCheck().fails(14, "ALL can only be used on the right-hand side of IN");
            assertQuery("DECLARE @x := ALL SELECT * FROM t WHERE s = @x").noLeakCheck().fails(14, "ALL can only be used on the right-hand side of IN");
            assertQuery("DECLARE @x := ALL SELECT * FROM t WHERE @x IN ('a')").noLeakCheck().fails(14, "ALL can only be used on the right-hand side of IN");
            assertQuery("DECLARE @x := ALL SELECT * FROM t WHERE @x IN @x").noLeakCheck().fails(14, "ALL can only be used on the right-hand side of IN");
            assertQuery("DECLARE @x := ALL SELECT * FROM t WHERE x IN @x + 1").noLeakCheck().fails(14, "ALL can only be used on the right-hand side of IN");
            assertQuery("DECLARE @x := ALL SELECT * FROM t WHERE x IN (@x + 1, 2)").noLeakCheck().fails(14, "ALL can only be used on the right-hand side of IN");
            assertQuery("DECLARE @x := ALL SELECT abs(@x) FROM t").noLeakCheck().fails(14, "ALL can only be used on the right-hand side of IN");
            assertQuery("DECLARE @x := ALL SELECT x FROM t ORDER BY @x").noLeakCheck().fails(14, "ALL can only be used on the right-hand side of IN");
            assertQuery("DECLARE @x := ALL SELECT row_number() OVER (PARTITION BY @x) FROM t")
                    .noLeakCheck()
                    .fails(14, "ALL can only be used on the right-hand side of IN");
            // a list holds values, and ALL is none
            assertQuery("DECLARE @x := ALL, @y := (@x, 'a') SELECT * FROM t WHERE s IN @y")
                    .noLeakCheck()
                    .fails(14, "ALL can only be used on the right-hand side of IN");
            // ALL is the whole list of an IN, never one member of a list, as it is written out
            final String notWholeList = "ALL must be the whole list of IN, as in x IN ALL or x IN (ALL)";
            assertQuery("DECLARE @x := ALL SELECT * FROM t WHERE x IN (@x, 7)").noLeakCheck().fails(14, notWholeList);
            assertQuery("DECLARE @x := ALL SELECT * FROM t WHERE x IN (7, @x, 8)").noLeakCheck().fails(14, notWholeList);
            assertQuery("DECLARE @x := ALL SELECT * FROM t WHERE x NOT IN (7, @x)").noLeakCheck().fails(14, notWholeList);
            assertQuery("DECLARE @x := ALL SELECT * FROM t WHERE s IN (@x, @x)").noLeakCheck().fails(14, notWholeList);
            assertQuery("DECLARE @l := ('a', 'b'), @x := ALL SELECT * FROM t WHERE s IN (@l, @x)").noLeakCheck().fails(32, notWholeList);
            assertQuery("DECLARE @x := ALL, @f := (x IN (@x, 7)) SELECT * FROM t WHERE @f").noLeakCheck().fails(14, notWholeList);
            assertQuery("SELECT * FROM t WHERE s IN ('a', ALL)").noLeakCheck().fails(33, notWholeList);
            assertQuery("CREATE VIEW v AS (DECLARE OVERRIDABLE @x := ALL SELECT * FROM t WHERE x IN (@x, 7))")
                    .noLeakCheck()
                    .fails(44, notWholeList);
            // and a reader's ALL in place of a view's list, reported in the reader's DECLARE
            execute("CREATE VIEW v_mixed AS (DECLARE OVERRIDABLE @x := (1, 2) SELECT * FROM t WHERE x IN (@x, 7))");
            drainWalAndViewQueues();
            assertQuery("DECLARE @x := ALL SELECT * FROM v_mixed").noLeakCheck().fails(14, notWholeList);
            // ALL is a declaration's whole value or no part of it
            assertQuery("DECLARE @x := (ALL) SELECT * FROM t WHERE s IN @x").noLeakCheck().fails(15, "missing operator");
            assertQuery("DECLARE @x := (ALL, 'a') SELECT * FROM t WHERE s IN @x").noLeakCheck().fails(15, "missing operator");
            assertQuery("DECLARE @x := ALL + 1 SELECT * FROM t WHERE s IN @x").noLeakCheck().fails(18, "function, literal or constant is expected");
            // a value that is no ALL, nor anything else, fails as it does without ALL
            assertQuery("DECLARE @x :=").noLeakCheck().fails(11, "too few arguments for ':=' [found=1,expected=2]");
            assertQuery("DECLARE @x := 'all SELECT 1").noLeakCheck().fails(14, "unclosed quoted string?");
            assertQuery("DECLARE @x := \"").noLeakCheck().fails(14, "unclosed quotation mark");
            assertQuery("DECLARE @x := ALL SELECT * FROM t WHERE").noLeakCheck().fails(34, "empty where clause");
            // A quoted "all" is a name, not the keyword.
            assertQuery("DECLARE @x := \"all\" SELECT * FROM t WHERE s IN @x").noLeakCheck().fails(14, "Invalid column: all");
        });
    }

    @Test
    public void testInAllFoldsThroughAndOrNot() throws Exception {
        assertMemoryLeak(() -> {
            createT();
            // IN ALL is TRUE and NOT IN ALL is FALSE: an AND keeps its other side, an OR around
            // TRUE is TRUE, and NOT turns one constant into the other.
            assertFoldsTo("SELECT * FROM t", "SELECT * FROM t WHERE s IN ALL");
            // ALL alone in brackets is the same list
            assertFoldsTo("SELECT * FROM t", "SELECT * FROM t WHERE s IN (ALL)");
            assertFoldsTo("SELECT * FROM t WHERE false", "SELECT * FROM t WHERE x > 1 AND s NOT IN (ALL)");
            assertFoldsTo("SELECT * FROM t", "SELECT * FROM t WHERE x IN ALL AND s IN ALL");
            assertFoldsTo("SELECT * FROM t WHERE x > 1", "SELECT * FROM t WHERE x > 1 AND s IN ALL");
            assertFoldsTo("SELECT * FROM t WHERE x > 1", "SELECT * FROM t WHERE s IN ALL AND x > 1");
            assertFoldsTo("SELECT * FROM t", "SELECT * FROM t WHERE x > 1 OR s IN ALL");
            assertFoldsTo("SELECT * FROM t WHERE false", "SELECT * FROM t WHERE x > 1 AND s NOT IN ALL");
            assertFoldsTo("SELECT * FROM t WHERE x > 1", "SELECT * FROM t WHERE x > 1 OR s NOT IN ALL");
            assertFoldsTo("SELECT * FROM t WHERE NOT (x > 1)", "SELECT * FROM t WHERE NOT (x > 1 AND s IN ALL)");
            assertFoldsTo("SELECT * FROM t WHERE false", "SELECT * FROM t WHERE NOT (x > 1 OR s IN ALL)");
            assertFoldsTo("SELECT * FROM t WHERE false", "SELECT * FROM t WHERE NOT (s IN ALL)");
            assertFoldsTo("SELECT * FROM t", "SELECT * FROM t WHERE NOT (NOT (s IN ALL))");
            assertFoldsTo("SELECT * FROM t WHERE false", "SELECT * FROM t WHERE x NOT IN ALL OR s NOT IN ALL");
            assertFoldsTo(
                    "SELECT * FROM t WHERE x < 3",
                    "SELECT * FROM t WHERE (x > 1 OR s IN ALL) AND (x < 3 OR s NOT IN ALL)"
            );
            assertFoldsTo(
                    "SELECT * FROM t WHERE x > 1 AND (s = 'a' OR x = 2)",
                    "SELECT * FROM t WHERE x > 1 AND (s = 'a' OR x = 2 OR x NOT IN ALL) AND s IN ALL"
            );
            // The tested value can be any expression, the constant NULL included.
            assertFoldsTo("SELECT * FROM t", "SELECT * FROM t WHERE x + 1 IN ALL AND NULL IN ALL AND 'a' IN ALL");
            // a call of another function is a predicate that tests rows
            assertFoldsTo("SELECT * FROM t WHERE is_leap_year(ts)", "SELECT * FROM t WHERE is_leap_year(ts) AND s IN ALL");
            // Under any operator other than AND, OR and NOT the predicate stays in the filter,
            // which evaluates it as TRUE.
            assertSqlCursors("SELECT * FROM t", "SELECT * FROM t WHERE (s IN ALL) = true");
            assertSqlCursors("SELECT * FROM t WHERE x > 1", "SELECT * FROM t WHERE CASE WHEN s IN ALL THEN x > 1 ELSE true END");
            // and an operator that takes no boolean still fails on it
            assertQuery("SELECT * FROM t WHERE -(x IN ALL) AND s IN ALL")
                    .noLeakCheck()
                    .fails(22, "there is no matching operator `-` with the argument type: BOOLEAN");
        });
    }

    @Test
    public void testInAllFuzz() throws Exception {
        assertMemoryLeak(() -> {
            createT();
            // Random filters of AND, OR and NOT over predicates that test rows and over IN ALL,
            // NOT IN ALL and the declared ALL. Each has to return what it returns with the
            // constants TRUE and FALSE in their place.
            final Rnd rnd = TestUtils.generateRandom(LOG);
            final StringSink actual = new StringSink();
            final StringSink reference = new StringSink();
            for (int i = 0; i < 200; i++) {
                actual.clear();
                reference.clear();
                appendRandomFilter(rnd, 4, actual, reference);
                final String declare = "DECLARE @all := ALL ";
                assertSqlCursors(
                        "SELECT * FROM t WHERE " + reference,
                        declare + "SELECT * FROM t WHERE " + actual
                );
                assertSqlCursors(
                        "SELECT s, count() FROM t WHERE " + reference + " ORDER BY s",
                        declare + "SELECT s, count() FROM t WHERE " + actual + " ORDER BY s"
                );
            }
        });
    }

    @Test
    public void testInAllHoldsForEveryType() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    CREATE TABLE types (
                        c_bool BOOLEAN, c_byte BYTE, c_short SHORT, c_char CHAR, c_int INT, c_long LONG, c_float FLOAT,
                        c_double DOUBLE, c_date DATE, c_ts TIMESTAMP, c_tsns TIMESTAMP_NS, c_sym SYMBOL, c_str STRING,
                        c_varchar VARCHAR, c_uuid UUID, c_ipv4 IPV4, c_long256 LONG256, c_geo GEOHASH(4c),
                        c_dec DECIMAL(18, 3), c_arr DOUBLE[], c_bin BINARY, ts TIMESTAMP
                    ) TIMESTAMP(ts) PARTITION BY DAY WAL""");
            // A row of values, a row with the NULL of each type, or its default where the type has
            // no NULL, and a row of a binary value.
            execute("""
                    INSERT INTO types VALUES (
                        true, 1, 2, 'c', 3, 4, 5.5, 6.5, '2024-01-01T00:00:00.000Z', '2024-01-01T01:00:00.000000Z',
                        '2024-01-01T01:00:00.000000000Z', 's', 'str', 'var', '11111111-1111-1111-1111-111111111111',
                        '1.1.1.1', '0x01', #u33d, 1.5m, ARRAY[1.0, 2.0], NULL, '2024-01-01T00:00:00.000000Z'
                    )""");
            execute("INSERT INTO types (ts) VALUES ('2024-01-02T00:00:00.000000Z')");
            execute("INSERT INTO types (c_bin, ts) SELECT rnd_bin(4, 4, 0), '2024-01-03T00:00:00.000000Z'::TIMESTAMP FROM long_sequence(1)");
            drainWalQueue();
            final String[] columns = {
                    "c_bool", "c_byte", "c_short", "c_char", "c_int", "c_long", "c_float", "c_double", "c_date", "c_ts",
                    "c_tsns", "c_sym", "c_str", "c_varchar", "c_uuid", "c_ipv4", "c_long256", "c_geo", "c_dec", "c_arr",
                    "c_bin"
            };
            final StringSink inAll = new StringSink();
            final StringSink notInAll = new StringSink();
            final StringSink header = new StringSink();
            final StringSink trueRow = new StringSink();
            final StringSink falseRow = new StringSink();
            for (int i = 0; i < columns.length; i++) {
                final String column = columns[i];
                if (i > 0) {
                    inAll.put(", ");
                    notInAll.put(", ");
                    header.put('\t');
                    trueRow.put('\t');
                    falseRow.put('\t');
                }
                inAll.put(column).put(" IN ALL ").put(column);
                notInAll.put(column).put(" NOT IN ALL ").put(column);
                header.put(column);
                trueRow.put("true");
                falseRow.put("false");

                // the filter goes for a column of any type
                assertFoldsTo("SELECT * FROM types", "SELECT * FROM types WHERE " + column + " IN ALL");
                assertFoldsTo("SELECT * FROM types WHERE false", "SELECT * FROM types WHERE " + column + " NOT IN ALL");
            }
            // and evaluates to TRUE for every value of every type, NULL included
            assertQuery("SELECT " + inAll + " FROM types")
                    .noLeakCheck()
                    .expectSize()
                    .returns(header + "\n" + trueRow + "\n" + trueRow + "\n" + trueRow + "\n");
            assertQuery("SELECT " + notInAll + " FROM types")
                    .noLeakCheck()
                    .expectSize()
                    .returns(header + "\n" + falseRow + "\n" + falseRow + "\n" + falseRow + "\n");
        });
    }

    @Test
    public void testInAllInJoinConditions() throws Exception {
        assertMemoryLeak(() -> {
            createT();
            createB();
            // A condition that still tests rows keeps its join, without the IN ALL.
            assertFoldsTo("SELECT * FROM t JOIN b ON t.s = b.s", "SELECT * FROM t JOIN b ON t.s = b.s AND b.y IN ALL");
            assertFoldsTo("SELECT * FROM t LEFT JOIN b ON t.s = b.s", "SELECT * FROM t LEFT JOIN b ON t.s = b.s AND b.y IN ALL");
            assertFoldsTo("SELECT * FROM t RIGHT JOIN b ON t.s = b.s", "SELECT * FROM t RIGHT JOIN b ON t.s = b.s AND t.x IN ALL");
            assertFoldsTo("SELECT * FROM t FULL JOIN b ON t.s = b.s", "SELECT * FROM t FULL JOIN b ON b.y IN ALL AND t.s = b.s");
            assertFoldsTo("SELECT * FROM t ASOF JOIN b ON t.s = b.s", "SELECT * FROM t ASOF JOIN b ON t.s = b.s AND b.y IN ALL");
            assertFoldsTo("SELECT * FROM t LT JOIN b ON t.s = b.s", "SELECT * FROM t LT JOIN b ON t.s = b.s AND b.y IN ALL");
            assertFoldsTo("SELECT * FROM t SPLICE JOIN b ON t.s = b.s", "SELECT * FROM t SPLICE JOIN b ON t.s = b.s AND b.y IN ALL");
            assertFoldsTo(
                    "SELECT t.ts, t.x, sum(b.y) FROM t WINDOW JOIN b ON t.s = b.s RANGE BETWEEN 2 DAYS PRECEDING AND 2 DAYS FOLLOWING",
                    "SELECT t.ts, t.x, sum(b.y) FROM t WINDOW JOIN b ON t.s = b.s AND b.y IN ALL RANGE BETWEEN 2 DAYS PRECEDING AND 2 DAYS FOLLOWING"
            );

            // A condition that folds to TRUE is no condition for the joins that read it as the
            // keys to match, and an inner join becomes the cross join it is.
            assertFoldsTo("SELECT * FROM t CROSS JOIN b", "SELECT * FROM t JOIN b ON b.y IN ALL");
            // a JOIN condition keeps its NOTs, which turn the constants around
            assertFoldsTo("SELECT * FROM t CROSS JOIN b", "SELECT * FROM t JOIN b ON NOT (b.y NOT IN ALL)");
            assertFoldsTo("SELECT * FROM t ASOF JOIN b", "SELECT * FROM t ASOF JOIN b ON b.y IN ALL");
            assertFoldsTo("SELECT * FROM t LT JOIN b", "SELECT * FROM t LT JOIN b ON b.y IN ALL");
            assertFoldsTo("SELECT * FROM t SPLICE JOIN b", "SELECT * FROM t SPLICE JOIN b ON t.x IN ALL");
            assertFoldsTo(
                    "SELECT t.ts, t.x, sum(b.y) FROM t WINDOW JOIN b RANGE BETWEEN 2 DAYS PRECEDING AND 2 DAYS FOLLOWING",
                    "SELECT t.ts, t.x, sum(b.y) FROM t WINDOW JOIN b ON b.y IN ALL RANGE BETWEEN 2 DAYS PRECEDING AND 2 DAYS FOLLOWING"
            );
            assertFoldsTo(
                    "SELECT t.ts, h.offset, q.y FROM t HORIZON JOIN b q LIST (0s, 1s) AS h",
                    "SELECT t.ts, h.offset, q.y FROM t HORIZON JOIN b q ON q.y IN ALL LIST (0s, 1s) AS h"
            );
            assertFoldsTo(
                    "SELECT h.offset, count() c, sum(q.y) sy FROM t HORIZON JOIN b q LIST (0s, 1s) AS h ORDER BY h.offset",
                    "SELECT h.offset, count() c, sum(q.y) sy FROM t HORIZON JOIN b q ON q.y IN ALL LIST (0s, 1s) AS h WHERE t.x IN ALL ORDER BY h.offset"
            );
            // An outer join keeps the rows that match nothing, so it keeps the constant.
            assertFoldsTo("SELECT * FROM t LEFT JOIN b ON true", "SELECT * FROM t LEFT JOIN b ON b.y IN ALL");
            assertFoldsTo("SELECT * FROM t RIGHT JOIN b ON true", "SELECT * FROM t RIGHT JOIN b ON t.x IN ALL");
            assertFoldsTo("SELECT * FROM t FULL JOIN b ON true", "SELECT * FROM t FULL JOIN b ON b.y IN ALL OR t.x = b.y");
            // A condition that folds to FALSE matches no row.
            assertFoldsTo("SELECT * FROM t JOIN b ON false", "SELECT * FROM t JOIN b ON b.y NOT IN ALL");
            assertFoldsTo("SELECT * FROM t LEFT JOIN b ON false", "SELECT * FROM t LEFT JOIN b ON b.y NOT IN ALL");
            assertFoldsTo("SELECT * FROM t LEFT JOIN b ON t.s = b.s AND false", "SELECT * FROM t LEFT JOIN b ON t.s = b.s AND b.y NOT IN ALL");
            // Multiple IN ALL conjuncts in a temporal or splice ON clause fold away recursively.
            assertFoldsTo("SELECT * FROM t ASOF JOIN b ON t.s = b.s", "SELECT * FROM t ASOF JOIN b ON t.s = b.s AND b.y IN ALL AND t.x IN ALL");
            assertFoldsTo("SELECT * FROM t LT JOIN b ON t.s = b.s", "SELECT * FROM t LT JOIN b ON t.s = b.s AND b.y IN ALL AND t.x IN ALL");
            assertFoldsTo("SELECT * FROM t SPLICE JOIN b ON t.s = b.s", "SELECT * FROM t SPLICE JOIN b ON t.s = b.s AND b.y IN ALL AND t.x IN ALL");
            assertFoldsTo("SELECT * FROM t ASOF JOIN b", "SELECT * FROM t ASOF JOIN b ON b.y IN ALL AND t.x IN ALL");
            assertFoldsTo("SELECT * FROM t SPLICE JOIN b", "SELECT * FROM t SPLICE JOIN b ON b.y IN ALL AND t.x IN ALL");
            // Connective-folded IN ALL predicates in temporal, splice, and keyed outer joins are symmetric under AND/OR commutation.
            assertFoldsTo("SELECT * FROM t ASOF JOIN b ON t.s = b.s", "SELECT * FROM t ASOF JOIN b ON t.s = b.s AND (b.y > 0 OR b.y IN ALL)");
            assertFoldsTo("SELECT * FROM t ASOF JOIN b ON t.s = b.s", "SELECT * FROM t ASOF JOIN b ON t.s = b.s AND NOT (b.y NOT IN ALL)");
            assertFoldsTo("SELECT * FROM t ASOF JOIN b ON t.s = b.s", "SELECT * FROM t ASOF JOIN b ON t.s = b.s AND NOT (b.y > 0 AND b.y NOT IN ALL)");
            assertFoldsTo("SELECT * FROM t ASOF JOIN b ON t.s = b.s", "SELECT * FROM t ASOF JOIN b ON t.s = b.s AND ((b.y IN ALL AND true) OR b.y > 10)");
            assertFoldsTo("SELECT * FROM t ASOF JOIN b ON t.s = b.s", "SELECT * FROM t ASOF JOIN b ON t.s = b.s AND ((true AND b.y IN ALL) OR b.y > 10)");
            assertFoldsTo("SELECT * FROM t ASOF JOIN b ON t.s = b.s", "SELECT * FROM t ASOF JOIN b ON t.s = b.s AND NOT ((b.y NOT IN ALL) OR false)");
            assertFoldsTo("SELECT * FROM t ASOF JOIN b ON t.s = b.s", "SELECT * FROM t ASOF JOIN b ON t.s = b.s AND NOT (false OR (b.y NOT IN ALL))");
            assertFoldsTo("SELECT * FROM t LT JOIN b ON t.s = b.s", "SELECT * FROM t LT JOIN b ON t.s = b.s AND ((b.y IN ALL AND true) OR b.y > 10)");
            assertFoldsTo("SELECT * FROM t SPLICE JOIN b ON t.s = b.s", "SELECT * FROM t SPLICE JOIN b ON t.s = b.s AND NOT ((b.y NOT IN ALL) OR false)");
            assertFoldsTo("SELECT * FROM t LEFT JOIN b ON t.s = b.s", "SELECT * FROM t LEFT JOIN b ON t.s = b.s AND (b.y IN ALL AND true)");
            assertFoldsTo("SELECT * FROM t LEFT JOIN b ON t.s = b.s", "SELECT * FROM t LEFT JOIN b ON t.s = b.s AND (true AND b.y IN ALL)");
            assertFoldsTo("SELECT * FROM t LEFT JOIN b ON t.s = b.s", "SELECT * FROM t LEFT JOIN b ON t.s = b.s AND ((b.y IN ALL AND true) OR b.y > 10)");
            assertFoldsTo("SELECT * FROM t LEFT JOIN b ON t.s = b.s", "SELECT * FROM t LEFT JOIN b ON t.s = b.s AND NOT ((b.y NOT IN ALL) OR false)");
            // An outer-key filter in a LATERAL ASOF/LT join survives when an IN ALL conjunct is stripped alongside it.
            assertFoldsTo(
                    "SELECT o.ts, l.y FROM t o CROSS JOIN LATERAL (SELECT b.y FROM t a ASOF JOIN b ON a.s = b.s AND b.s = o.s) l ORDER BY o.ts",
                    "SELECT o.ts, l.y FROM t o CROSS JOIN LATERAL (SELECT b.y FROM t a ASOF JOIN b ON a.s = b.s AND b.s = o.s AND b.y IN ALL) l ORDER BY o.ts"
            );
            assertFoldsTo(
                    "SELECT o.ts, l.y FROM t o CROSS JOIN LATERAL (SELECT b.y FROM t a LT JOIN b ON a.s = b.s AND b.s = o.s) l ORDER BY o.ts",
                    "SELECT o.ts, l.y FROM t o CROSS JOIN LATERAL (SELECT b.y FROM t a LT JOIN b ON a.s = b.s AND b.s = o.s AND b.y IN ALL) l ORDER BY o.ts"
            );
            // The joins that take only keys take no constant or non-key filter: the unsupported condition fails.
            assertQuery("SELECT * FROM t ASOF JOIN b ON b.y NOT IN ALL")
                    .noLeakCheck()
                    .fails(35, "unsupported ASOF join expression [expr='not(b.y in all)']");
            assertQuery("SELECT * FROM t LT JOIN b ON b.y NOT IN ALL")
                    .noLeakCheck()
                    .fails(33, "unsupported LT join expression [expr='not(b.y in all)']");
            assertQuery("SELECT * FROM t SPLICE JOIN b ON b.y NOT IN ALL")
                    .noLeakCheck()
                    .fails(37, "unsupported SPLICE join expression [expr='not(b.y in all)']");
            assertQuery("SELECT * FROM t ASOF JOIN b ON t.s = b.s AND (b.y > 10 OR b.y NOT IN ALL)")
                    .noLeakCheck()
                    .fails(55, "unsupported ASOF join expression [expr='b.y > 10 or not(b.y in all)']");
            assertQuery("SELECT * FROM t ASOF JOIN b ON t.s = b.s AND (b.y IN ALL) = true")
                    .noLeakCheck()
                    .fails(58, "unsupported ASOF join expression [expr='b.y in all = true']");
            assertQuery("SELECT * FROM t ASOF JOIN b ON t.s = b.s AND (b.y IN ALL OR true)")
                    .noLeakCheck()
                    .fails(57, "unsupported ASOF join expression [expr='b.y in all or true']");
            assertQuery("SELECT * FROM t ASOF JOIN b ON t.s = b.s AND (b.y NOT IN ALL OR true)")
                    .noLeakCheck()
                    .fails(61, "unsupported ASOF join expression [expr='not(b.y in all) or true']");
            assertQuery("SELECT * FROM t LT JOIN b ON t.s = b.s AND (b.y NOT IN ALL OR true)")
                    .noLeakCheck()
                    .fails(59, "unsupported LT join expression [expr='not(b.y in all) or true']");
            assertQuery("SELECT * FROM t SPLICE JOIN b ON t.s = b.s AND (b.y NOT IN ALL OR true)")
                    .noLeakCheck()
                    .fails(63, "unsupported SPLICE join expression [expr='not(b.y in all) or true']");
            assertQuery("SELECT * FROM t SPLICE JOIN b ON b.y IN ALL AND b.y > 10")
                    .noLeakCheck()
                    .fails(52, "unsupported SPLICE join expression [expr='b.y > 10']");
            // Right-hand plain absorbing constants (`OR true`, `NOT (... AND false)`) clear isInAllFolded and are
            // rejected by ASOF/LT/SPLICE ON validation.
            assertQuery("SELECT * FROM t ASOF JOIN b ON t.s = b.s AND ((b.y > 0 AND b.y IN ALL) OR true)")
                    .noLeakCheck()
                    .fails(71, "unsupported ASOF join expression [expr='b.y > 0 and b.y in all or true']");
            assertQuery("SELECT * FROM t LT JOIN b ON t.s = b.s AND NOT ((b.y > 0 AND b.y IN ALL) AND false)")
                    .noLeakCheck()
                    .fails(43, "unsupported LT join expression [expr='not(b.y > 0 and b.y in all and false)']");
            assertQuery("SELECT * FROM t SPLICE JOIN b ON t.s = b.s AND ((b.y > 0 AND b.y IN ALL) OR true)")
                    .noLeakCheck()
                    .fails(73, "unsupported SPLICE join expression [expr='b.y > 0 and b.y in all or true']");
            assertQuery("SELECT * FROM t SPLICE JOIN b ON t.s = b.s AND NOT ((b.y > 0 AND b.y IN ALL) AND false)")
                    .noLeakCheck()
                    .fails(47, "unsupported SPLICE join expression [expr='not(b.y > 0 and b.y in all and false)']");

            // ASOF/LT joins with an IN ALL-only ON residual after a non-equi RIGHT/FULL join strip the IN ALL
            // conjunct before rejecting on a master-nulling join; a non-IN ALL residual still rejects.
            assertFoldsTo(
                    "SELECT * FROM t a RIGHT JOIN b ON a.s != b.s ASOF JOIN t c",
                    "SELECT * FROM t a RIGHT JOIN b ON a.s != b.s ASOF JOIN t c ON c.x IN ALL"
            );
            assertFoldsTo(
                    "SELECT * FROM t a FULL JOIN b ON a.s != b.s LT JOIN t c",
                    "DECLARE @v := ALL SELECT * FROM t a FULL JOIN b ON a.s != b.s LT JOIN t c ON c.x IN @v"
            );
            assertQuery("SELECT * FROM t a RIGHT JOIN b ON a.s != b.s ASOF JOIN t c ON c.x IN ALL AND c.x > 0")
                    .noLeakCheck()
                    .fails(45, "left side of time series join has no timestamp");
            assertQuery("SELECT * FROM t a FULL JOIN b ON a.s != b.s LT JOIN t c ON c.x IN ALL AND c.x > 0")
                    .noLeakCheck()
                    .fails(44, "left side of time series join has no timestamp");

            // IN ALL in inner/outer join ON clauses does not emit spurious ordering constraints or block Outer Cross Join lifting.
            assertFoldsTo(
                    "SELECT * FROM t a CROSS JOIN b RIGHT JOIN t c ON a.s = c.s",
                    "SELECT * FROM t a JOIN b ON b.y IN ALL RIGHT JOIN t c ON a.s = c.s"
            );
            assertFoldsTo(
                    "SELECT * FROM t a CROSS JOIN b FULL JOIN t c ON a.s = c.s",
                    "DECLARE @v := ALL SELECT * FROM t a JOIN b ON b.y IN @v FULL JOIN t c ON a.s = c.s"
            );
            assertFoldsTo(
                    "SELECT * FROM t a CROSS JOIN b LEFT JOIN t c ON a.s = c.s RIGHT JOIN b d ON a.s = d.s",
                    "SELECT * FROM t a CROSS JOIN b LEFT JOIN t c ON a.s = c.s AND b.y IN ALL RIGHT JOIN b d ON a.s = d.s"
            );
            assertFoldsTo(
                    "SELECT * FROM t a CROSS JOIN b LEFT JOIN t c ON a.s = c.s FULL JOIN b d ON a.s = d.s",
                    "DECLARE @v := ALL SELECT * FROM t a CROSS JOIN b LEFT JOIN t c ON a.s = c.s AND b.y IN @v FULL JOIN b d ON a.s = d.s"
            );
            assertFoldsTo(
                    "SELECT * FROM t a CROSS JOIN b LEFT JOIN t c ON a.s = c.s",
                    "SELECT * FROM t a CROSS JOIN b LEFT JOIN t c ON a.s = c.s AND b.y IN ALL"
            );
            assertFoldsTo(
                    "SELECT * FROM t a LEFT JOIN b ON a.s = b.s CROSS JOIN t c",
                    "SELECT * FROM t a LEFT JOIN b ON a.s = b.s AND c.x IN ALL CROSS JOIN t c"
            );
            assertFoldsTo(
                    "SELECT * FROM t a JOIN b ON a.s = b.s CROSS JOIN t c RIGHT JOIN b d ON a.s = d.s",
                    "SELECT * FROM t a JOIN b ON a.s = b.s AND c.x IN ALL CROSS JOIN t c RIGHT JOIN b d ON a.s = d.s"
            );

            // IN ALL in a WHERE clause of a join goes before the join analysis, so the filter left
            // is the one the query writes without it.
            assertFoldsTo(
                    "SELECT * FROM t JOIN b ON t.s = b.s WHERE t.x > 1",
                    "SELECT * FROM t JOIN b ON t.s = b.s WHERE t.x > 1 AND b.y IN ALL AND t.s IN ALL"
            );
            assertFoldsTo("SELECT * FROM t LEFT JOIN b ON t.s = b.s", "SELECT * FROM t LEFT JOIN b ON t.s = b.s WHERE b.y IN ALL");
            // Unkeyed outer joins reduced to INNER by FilterPushdown drop their IN ALL ON residual identically to ON true.
            assertFoldsTo(
                    "SELECT * FROM (SELECT t.x, b.y FROM t LEFT JOIN b ON true) WHERE y > 10",
                    "SELECT * FROM (SELECT t.x, b.y FROM t LEFT JOIN b ON b.y IN ALL) WHERE y > 10"
            );
            assertFoldsTo(
                    "SELECT * FROM (SELECT t.x, b.y FROM t LEFT JOIN b ON true) WHERE y > 10",
                    "DECLARE @v := ALL SELECT * FROM (SELECT t.x, b.y FROM t LEFT JOIN b ON b.y IN @v) WHERE y > 10"
            );
            assertFoldsTo(
                    "SELECT * FROM (SELECT t.x, b.y FROM t LEFT JOIN b ON true) WHERE y > 10",
                    "SELECT * FROM (SELECT t.x, b.y FROM t LEFT JOIN b ON true AND b.y IN ALL) WHERE y > 10"
            );
            assertFoldsTo(
                    "SELECT * FROM (SELECT t.x, b.y FROM t RIGHT JOIN b ON true) WHERE x > 1",
                    "SELECT * FROM (SELECT t.x, b.y FROM t RIGHT JOIN b ON t.x IN ALL) WHERE x > 1"
            );
            assertFoldsTo(
                    "SELECT * FROM (SELECT t.x, b.y FROM t FULL JOIN b ON true) WHERE x > 1 AND y > 10",
                    "SELECT * FROM (SELECT t.x, b.y FROM t FULL JOIN b ON b.y IN ALL) WHERE x > 1 AND y > 10"
            );
            assertFoldsTo(
                    "SELECT * FROM (SELECT t.x, b.y FROM t LEFT JOIN b ON true WHERE substring(t.s, 1, t.x) = 'a') WHERE y > 10",
                    "SELECT * FROM (SELECT t.x, b.y FROM t LEFT JOIN b ON b.y IN ALL WHERE substring(t.s, 1, t.x) = 'a') WHERE y > 10"
            );
            // Reduced outer joins with NOT IN ALL / NOT IN @v (unkeyed and keyed) plan identically to ON false.
            assertFoldsTo(
                    "SELECT * FROM (SELECT t.x, b.y FROM t LEFT JOIN b ON false) WHERE y > 10",
                    "SELECT * FROM (SELECT t.x, b.y FROM t LEFT JOIN b ON b.y NOT IN ALL) WHERE y > 10"
            );
            assertFoldsTo(
                    "SELECT * FROM (SELECT t.x, b.y FROM t LEFT JOIN b ON false) WHERE y > 10",
                    "DECLARE @v := ALL SELECT * FROM (SELECT t.x, b.y FROM t LEFT JOIN b ON b.y NOT IN @v) WHERE y > 10"
            );
            assertFoldsTo(
                    "SELECT * FROM (SELECT t.x, b.y FROM t RIGHT JOIN b ON false) WHERE x > 1",
                    "SELECT * FROM (SELECT t.x, b.y FROM t RIGHT JOIN b ON t.x NOT IN ALL) WHERE x > 1"
            );
            assertFoldsTo(
                    "SELECT * FROM (SELECT t.x, b.y FROM t RIGHT JOIN b ON false) WHERE x > 1",
                    "DECLARE @v := ALL SELECT * FROM (SELECT t.x, b.y FROM t RIGHT JOIN b ON t.x NOT IN @v) WHERE x > 1"
            );
            assertFoldsTo(
                    "SELECT * FROM (SELECT t.x, b.y FROM t FULL JOIN b ON false) WHERE x > 1 AND y > 10",
                    "SELECT * FROM (SELECT t.x, b.y FROM t FULL JOIN b ON b.y NOT IN ALL) WHERE x > 1 AND y > 10"
            );
            assertFoldsTo(
                    "SELECT * FROM (SELECT t.x, b.y FROM t FULL JOIN b ON false) WHERE x > 1 AND y > 10",
                    "DECLARE @v := ALL SELECT * FROM (SELECT t.x, b.y FROM t FULL JOIN b ON b.y NOT IN @v) WHERE x > 1 AND y > 10"
            );
            assertFoldsTo(
                    "SELECT * FROM (SELECT t.x, b.y FROM t LEFT JOIN b ON t.s = b.s AND false) WHERE y > 10",
                    "SELECT * FROM (SELECT t.x, b.y FROM t LEFT JOIN b ON t.s = b.s AND b.y NOT IN ALL) WHERE y > 10"
            );
            assertFoldsTo(
                    "SELECT * FROM (SELECT t.x, b.y FROM t RIGHT JOIN b ON t.s = b.s AND false) WHERE x > 1",
                    "DECLARE @v := ALL SELECT * FROM (SELECT t.x, b.y FROM t RIGHT JOIN b ON t.s = b.s AND t.x NOT IN @v) WHERE x > 1"
            );
            assertFoldsTo(
                    "SELECT * FROM (SELECT t.x, b.y FROM t FULL JOIN b ON t.s = b.s AND false) WHERE x > 1 AND y > 10",
                    "DECLARE @v := ALL SELECT * FROM (SELECT t.x, b.y FROM t FULL JOIN b ON t.s = b.s AND b.y NOT IN @v) WHERE x > 1 AND y > 10"
            );
        });
    }

    @Test
    public void testInAllForwardJoinReferencesRejected() throws Exception {
        assertMemoryLeak(() -> {
            createT();
            createB();
            // Forward IN ALL / NOT IN ALL references on INNER or LATERAL INNER before RIGHT/FULL/SPLICE must throw
            // SqlException (never NPE in collectForwardConditions).
            final String[] barrierJoins = {
                    "RIGHT JOIN t c ON a.s = c.s",
                    "FULL JOIN t c ON a.s = c.s",
                    "SPLICE JOIN t c ON a.s = c.s"
            };
            final String[] innerPredicates = {
                    "c.x IN ALL",
                    "c.x NOT IN ALL",
                    "c.x IN @v",
                    "c.x NOT IN @v"
            };
            for (String barrier : barrierJoins) {
                for (String pred : innerPredicates) {
                    final String prefix = pred.contains("@v") ? "DECLARE @v := ALL " : "";
                    assertQuery(prefix + "SELECT a.x, b.y, c.x FROM t a JOIN b ON " + pred + " " + barrier)
                            .noLeakCheck()
                            .failsWith("join condition references a table joined later [column=c.x]");
                    assertQuery(prefix + "SELECT a.x, l.y, c.x FROM t a JOIN LATERAL (SELECT b.y FROM b WHERE b.s = a.s) l ON " + pred + " " + barrier)
                            .noLeakCheck()
                            .failsWith("join condition references a table joined later [column=c.x]");
                }
            }
            // Strict barrier joins (RIGHT, FULL, ASOF, LT, SPLICE) always reject forward references even inside IN ALL.
            final String[] strictBarrierQueries = {
                    "SELECT a.x, b.y, c.x FROM t a RIGHT JOIN b ON a.s = b.s AND c.x IN ALL JOIN t c ON a.s = c.s",
                    "SELECT a.x, b.y, c.x FROM t a RIGHT JOIN b ON a.s = b.s AND c.x NOT IN ALL JOIN t c ON a.s = c.s",
                    "DECLARE @v := ALL SELECT a.x, b.y, c.x FROM t a RIGHT JOIN b ON a.s = b.s AND c.x IN @v JOIN t c ON a.s = c.s",
                    "SELECT a.x, b.y, c.x FROM t a FULL JOIN b ON a.s = b.s AND c.x IN ALL JOIN t c ON a.s = c.s",
                    "SELECT a.x, b.y, c.x FROM t a FULL JOIN b ON a.s = b.s AND c.x NOT IN ALL JOIN t c ON a.s = c.s",
                    "DECLARE @v := ALL SELECT a.x, b.y, c.x FROM t a FULL JOIN b ON a.s = b.s AND c.x IN @v JOIN t c ON a.s = c.s",
                    "SELECT a.x, b.y, c.x FROM t a ASOF JOIN b ON a.s = b.s AND c.x IN ALL JOIN t c ON a.s = c.s",
                    "SELECT a.x, b.y, c.x FROM t a ASOF JOIN b ON a.s = b.s AND c.x NOT IN ALL JOIN t c ON a.s = c.s",
                    "SELECT a.x, b.y, c.x FROM t a LT JOIN b ON a.s = b.s AND c.x IN ALL JOIN t c ON a.s = c.s",
                    "SELECT a.x, b.y, c.x FROM t a SPLICE JOIN b ON a.s = b.s AND c.x IN ALL JOIN t c ON a.s = c.s"
            };
            for (String sql : strictBarrierQueries) {
                assertQuery(sql)
                        .noLeakCheck()
                        .failsWith("join condition references a table joined later [column=c.x]");
            }
        });
    }

    @Test
    public void testInAllInTemporalJoinWithAdministrativeFunction() throws Exception {
        assertMemoryLeak(() -> {
            createT();
            createB();
            execute("CREATE TABLE data (cat VARCHAR, val INT)");
            execute("INSERT INTO data VALUES ('a', 42)");
            final ObjList<FunctionFactoryDescriptor> descriptors = new ObjList<>();
            descriptors.add(new FunctionFactoryDescriptor(new FunctionFactory() {
                @Override
                public Constness getConstness() {
                    return Constness.CONSTANT;
                }

                @Override
                public int getExecutionRequirements() {
                    return SqlExecutionRequirements.REQUIRES_ENTERPRISE_SECURITY_CONTEXT;
                }

                @Override
                public int getResultType(IntList argTypes) {
                    return ColumnType.STRING;
                }

                @Override
                public String getSignature() {
                    return "admin_in_all_test()";
                }

                @Override
                public Function newInstance(
                        int position,
                        ObjList<Function> args,
                        IntList argPositions,
                        CairoConfiguration configuration,
                        SqlExecutionContext executionContext
                ) {
                    return StrConstant.newInstance("a");
                }
            }));
            final var factories = engine.getFunctionFactoryCache().getFactories();
            Assert.assertNull(factories.get("admin_in_all_test"));
            factories.put("admin_in_all_test", descriptors);
            try {
                // Ad-hoc ASOF/LT/SPLICE joins with an administrative function inside IN ALL succeed.
                assertFoldsTo(
                        "SELECT * FROM t ASOF JOIN b ON t.s = b.s",
                        "SELECT * FROM t ASOF JOIN b ON t.s = b.s AND admin_in_all_test() IN ALL"
                );
                assertFoldsTo(
                        "SELECT * FROM t LT JOIN b ON t.s = b.s",
                        "SELECT * FROM t LT JOIN b ON t.s = b.s AND admin_in_all_test() IN ALL"
                );
                assertFoldsTo(
                        "SELECT * FROM t SPLICE JOIN b ON t.s = b.s",
                        "SELECT * FROM t SPLICE JOIN b ON t.s = b.s AND admin_in_all_test() IN ALL"
                );
                // Materialized view compile reports the administrative function error instead of an ASOF syntax error.
                assertQuery("CREATE MATERIALIZED VIEW mv_admin_in_all WITH BASE t AS ("
                        + "SELECT t.ts, count() AS cnt FROM t ASOF JOIN b ON t.s = b.s AND admin_in_all_test() IN ALL SAMPLE BY 1h)")
                        .noLeakCheck()
                        .failsWith("administrative function cannot be used in materialized view: admin_in_all_test");
                // View PIVOT IN subquery still rejects administrative functions inside IN ALL.
                assertQuery("CREATE VIEW v_admin_pivot_in_all AS ("
                        + "SELECT * FROM data PIVOT (SUM(val) FOR cat IN ("
                        + "SELECT t.s FROM t ASOF JOIN b ON t.s = b.s AND admin_in_all_test() IN ALL)))")
                        .noLeakCheck()
                        .failsWith("administrative function cannot be used in view PIVOT IN subquery: admin_in_all_test");
                // Nested subqueries inside a view PIVOT IN subquery also reject administrative functions in
                // ASOF/LT/SPLICE ON ... AND <admin>() IN ALL (where JoinBinder strips IN ALL-folded TRUE conjuncts).
                for (String joinKind : new String[]{"ASOF", "LT", "SPLICE"}) {
                    assertQuery("CREATE VIEW v_admin_nested_pivot_from_" + joinKind.toLowerCase() + " AS ("
                            + "SELECT * FROM data PIVOT (SUM(val) FOR cat IN ("
                            + "SELECT s FROM (SELECT t.s FROM t " + joinKind + " JOIN b ON t.s = b.s AND admin_in_all_test() IN ALL))))")
                            .noLeakCheck()
                            .failsWith("administrative function cannot be used in view PIVOT IN subquery: admin_in_all_test");
                    assertQuery("CREATE VIEW v_admin_nested_pivot_in_" + joinKind.toLowerCase() + " AS ("
                            + "SELECT * FROM data PIVOT (SUM(val) FOR cat IN ("
                            + "SELECT t.s FROM t WHERE t.s IN (SELECT t.s FROM t " + joinKind + " JOIN b ON t.s = b.s AND admin_in_all_test() IN ALL))))")
                            .noLeakCheck()
                            .failsWith("administrative function cannot be used in view PIVOT IN subquery: admin_in_all_test");
                }
            } finally {
                factories.remove("admin_in_all_test");
            }
        });
    }

    @Test
    public void testInAllInLateralBodyOnOuterColumn() throws Exception {
        assertMemoryLeak(() -> {
            createT();
            createB();
            // A LATERAL body that names a column of the outer query only in IN ALL reads nothing of the outer row:
            // the body plans as it does without the predicate, not as one correlated on that column.
            assertFoldsTo(
                    "SELECT o.ts, o.x, l.y FROM t o CROSS JOIN LATERAL (SELECT y FROM b LIMIT 1) l",
                    "SELECT o.ts, o.x, l.y FROM t o CROSS JOIN LATERAL (SELECT y FROM b WHERE o.s IN ALL LIMIT 1) l"
            );
            assertFoldsTo(
                    "SELECT o.ts, o.x, l.y FROM t o CROSS JOIN LATERAL (SELECT y FROM b) l",
                    "SELECT o.ts, o.x, l.y FROM t o CROSS JOIN LATERAL (SELECT y FROM b WHERE o.s IN (ALL)) l"
            );
            assertFoldsTo(
                    "SELECT o.ts, o.x, l.y FROM t o CROSS JOIN LATERAL (SELECT y FROM b ORDER BY y DESC LIMIT 1) l",
                    "DECLARE @v := ALL SELECT o.ts, o.x, l.y FROM t o CROSS JOIN LATERAL (SELECT y FROM b WHERE o.s IN @v ORDER BY y DESC LIMIT 1) l"
            );
            assertFoldsTo(
                    "SELECT o.ts, o.x, l.y FROM t o LEFT JOIN LATERAL (SELECT y FROM b WHERE b.y > 15) l ON true",
                    "SELECT o.ts, o.x, l.y FROM t o LEFT JOIN LATERAL (SELECT y FROM b WHERE b.y > 15 AND o.s IN ALL) l ON true"
            );
            // an unqualified name of a column the outer query has, and an outer table without an alias
            assertFoldsTo(
                    "SELECT o.ts, l.c FROM t o CROSS JOIN LATERAL (SELECT count() c FROM b) l",
                    "SELECT o.ts, l.c FROM t o CROSS JOIN LATERAL (SELECT count() c FROM b WHERE x IN ALL) l"
            );
            assertFoldsTo(
                    "SELECT t.ts, l.y FROM t CROSS JOIN LATERAL (SELECT y FROM b LIMIT 1) l",
                    "SELECT t.ts, l.y FROM t CROSS JOIN LATERAL (SELECT y FROM b WHERE t.s IN ALL LIMIT 1) l"
            );
            // a body that reads a sub-query, a list and a sub-query in the filter, and the joins and the set
            // operations of a body
            assertFoldsTo(
                    "SELECT o.ts, l.y FROM t o CROSS JOIN LATERAL (SELECT y FROM (SELECT y FROM b) LIMIT 1) l",
                    "SELECT o.ts, l.y FROM t o CROSS JOIN LATERAL (SELECT y FROM (SELECT y FROM b) WHERE o.s IN ALL LIMIT 1) l"
            );
            assertFoldsTo(
                    "SELECT o.ts, l.y FROM t o CROSS JOIN LATERAL (SELECT y FROM (SELECT y FROM b) LIMIT 1) l",
                    "SELECT o.ts, l.y FROM t o CROSS JOIN LATERAL (SELECT y FROM (SELECT y FROM b) WHERE y IN ALL LIMIT 1) l"
            );
            assertFoldsTo(
                    "SELECT o.ts, l.y FROM t o CROSS JOIN LATERAL (SELECT y FROM b WHERE b.y IN (10, 20, 30) LIMIT 1) l",
                    "SELECT o.ts, l.y FROM t o CROSS JOIN LATERAL (SELECT y FROM b WHERE b.y IN (10, 20, 30) AND o.s IN ALL LIMIT 1) l"
            );
            assertFoldsTo(
                    "SELECT o.ts, l.y FROM t o CROSS JOIN LATERAL (SELECT y FROM b LIMIT 1) l",
                    "SELECT o.ts, l.y FROM t o CROSS JOIN LATERAL (SELECT y FROM b WHERE (SELECT max(y) FROM b) IN ALL LIMIT 1) l"
            );
            assertFoldsTo(
                    "SELECT o.ts, l.y FROM t o CROSS JOIN LATERAL (SELECT b.y FROM b JOIN b c ON b.s = c.s LIMIT 1) l",
                    "SELECT o.ts, l.y FROM t o CROSS JOIN LATERAL (SELECT b.y FROM b JOIN b c ON b.s = c.s AND o.s IN ALL LIMIT 1) l"
            );
            assertFoldsTo(
                    "SELECT o.ts, l.y FROM t o CROSS JOIN LATERAL (SELECT b.y FROM b LEFT JOIN b c ON b.s = c.s LIMIT 1) l",
                    "SELECT o.ts, l.y FROM t o CROSS JOIN LATERAL (SELECT b.y FROM b LEFT JOIN b c ON b.s = c.s AND o.s IN ALL LIMIT 1) l"
            );
            assertFoldsTo(
                    "SELECT o.ts, l.y FROM t o CROSS JOIN LATERAL (SELECT b.y FROM b CROSS JOIN b c LIMIT 1) l",
                    "SELECT o.ts, l.y FROM t o CROSS JOIN LATERAL (SELECT b.y FROM b JOIN b c ON o.s IN ALL LIMIT 1) l"
            );
            assertFoldsTo(
                    "SELECT o.ts, l.y FROM t o CROSS JOIN LATERAL (SELECT y FROM b UNION ALL SELECT y FROM b) l",
                    "SELECT o.ts, l.y FROM t o CROSS JOIN LATERAL (SELECT y FROM b WHERE o.s IN ALL UNION ALL SELECT y FROM b WHERE o.x IN ALL) l"
            );
            // A correlated predicate that the IN ALL decides goes with it, and one that it leaves correlates the
            // body on its columns alone.
            assertFoldsTo(
                    "SELECT o.ts, o.x, l.y FROM t o CROSS JOIN LATERAL (SELECT y FROM b) l",
                    "SELECT o.ts, o.x, l.y FROM t o CROSS JOIN LATERAL (SELECT y FROM b WHERE b.y > o.x OR o.s IN ALL) l"
            );
            assertFoldsTo(
                    "SELECT o.ts, o.x, l.y FROM t o CROSS JOIN LATERAL (SELECT y FROM b WHERE b.y > o.x) l ORDER BY o.ts, l.y",
                    "SELECT o.ts, o.x, l.y FROM t o CROSS JOIN LATERAL (SELECT y FROM b WHERE b.y > o.x AND o.s IN ALL) l ORDER BY o.ts, l.y"
            );
            assertFoldsTo(
                    "SELECT o.ts, o.x, l.y FROM t o CROSS JOIN LATERAL (SELECT y FROM b WHERE false) l",
                    "SELECT o.ts, o.x, l.y FROM t o CROSS JOIN LATERAL (SELECT y FROM b WHERE o.s NOT IN ALL) l"
            );
            // a LATERAL body inside another one
            assertFoldsTo(
                    "SELECT o.ts, l.y FROM t o CROSS JOIN LATERAL (SELECT i.y FROM b i CROSS JOIN LATERAL (SELECT y FROM b LIMIT 1) j) l",
                    "SELECT o.ts, l.y FROM t o CROSS JOIN LATERAL (SELECT i.y FROM b i CROSS JOIN LATERAL (SELECT y FROM b WHERE i.s IN ALL LIMIT 1) j) l"
            );
            // and a view that defaults its parameter to ALL
            execute("CREATE VIEW v_lateral AS (DECLARE OVERRIDABLE @v := ALL SELECT o.ts, o.x, l.y FROM t o CROSS JOIN LATERAL (SELECT y FROM b WHERE o.s IN @v LIMIT 1) l)");
            drainWalAndViewQueues();
            assertFoldsTo(
                    "SELECT o.ts, o.x, l.y FROM t o CROSS JOIN LATERAL (SELECT y FROM b LIMIT 1) l",
                    "SELECT * FROM v_lateral"
            );
            assertSqlCursors(
                    "SELECT o.ts, o.x, l.y FROM t o CROSS JOIN LATERAL (SELECT y FROM b WHERE o.s IN ('a') LIMIT 1) l",
                    "DECLARE @v := ('a',) SELECT * FROM v_lateral"
            );
            // The names are checked whatever folds, as anywhere else.
            assertQuery("SELECT o.ts, l.y FROM t o CROSS JOIN LATERAL (SELECT y FROM b WHERE o.nosuch IN ALL LIMIT 1) l")
                    .noLeakCheck()
                    .fails(68, "Invalid table name or alias");
            assertQuery("SELECT o.ts, l.y FROM t o CROSS JOIN LATERAL (SELECT y FROM b WHERE b.nosuch IN ALL LIMIT 1) l")
                    .noLeakCheck()
                    .fails(68, "Invalid column: b.nosuch");
            assertQuery("SELECT o.ts, l.y FROM t o CROSS JOIN LATERAL (SELECT y FROM b WHERE nosuch IN ALL LIMIT 1) l")
                    .noLeakCheck()
                    .fails(68, "Invalid column: nosuch");
            assertQuery("SELECT o.ts, l.y FROM t o CROSS JOIN LATERAL (SELECT y FROM b WHERE q.s IN ALL LIMIT 1) l")
                    .noLeakCheck()
                    .fails(68, "Invalid table name or alias");
            assertQuery("SELECT o.ts, l.y FROM t o CROSS JOIN LATERAL (SELECT y FROM b WHERE o.s.x IN ALL LIMIT 1) l")
                    .noLeakCheck()
                    .fails(68, "Invalid table name or alias");
            // the outer query joins z after the body
            assertQuery("SELECT o.ts, l.y FROM t o CROSS JOIN LATERAL (SELECT y FROM b WHERE z.s IN ALL LIMIT 1) l CROSS JOIN b z")
                    .noLeakCheck()
                    .fails(68, "Invalid table name or alias");
            assertQuery("SELECT o.ts, l.y FROM t o CROSS JOIN LATERAL (SELECT y FROM b WHERE b.nosuch IN (1, 2, 3) AND o.s IN ALL LIMIT 1) l")
                    .noLeakCheck()
                    .fails(68, "Invalid column: b.nosuch");
            assertQuery("SELECT o.ts, l.y FROM t o CROSS JOIN LATERAL (SELECT b.y FROM b JOIN b c ON b.s = c.s AND c.nosuch IN ALL LIMIT 1) l")
                    .noLeakCheck()
                    .fails(90, "Invalid column: c.nosuch");
            assertQuery("SELECT o.ts, l.z FROM t o CROSS JOIN LATERAL (SELECT y + 1 AS z FROM b WHERE z IN ALL LIMIT 1) l")
                    .noLeakCheck()
                    .fails(77, "Invalid column: z");
            assertQuery("SELECT o.x AS xx, l.y FROM t o CROSS JOIN LATERAL (SELECT y FROM b WHERE xx IN ALL LIMIT 1) l")
                    .noLeakCheck()
                    .fails(73, "Invalid column: xx");
            assertQuery("SELECT o.ts, l.y FROM t o CROSS JOIN LATERAL (SELECT b.y FROM b JOIN b c ON b.s = c.s WHERE y IN ALL LIMIT 1) l")
                    .noLeakCheck()
                    .fails(92, "Ambiguous column [name=y]");
        });
    }

    @Test
    public void testInAllInMaterializedView() throws Exception {
        assertMemoryLeak(() -> {
            createT();
            // The SQL of a materialized view is parsed again on every refresh.
            execute("CREATE MATERIALIZED VIEW mv AS (SELECT ts, count() c, sum(x) sx FROM t WHERE s IN ALL SAMPLE BY 1d)");
            execute("CREATE MATERIALIZED VIEW mv_none AS (SELECT ts, count() c FROM t WHERE s NOT IN ALL SAMPLE BY 1d)");
            drainWalAndMatViewQueues();
            assertQuery("mv")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            ts\tc\tsx
                            2024-01-01T00:00:00.000000Z\t1\t1
                            2024-01-02T00:00:00.000000Z\t1\t2
                            2024-01-03T00:00:00.000000Z\t1\t3
                            2024-01-04T00:00:00.000000Z\t1\tnull
                            """);
            assertQuery("mv_none").noLeakCheck().expectSize().timestamp("ts").returns("ts\tc\n");
            execute("INSERT INTO t VALUES ('c', 5, '2024-01-04T01:00:00.000000Z')");
            drainWalAndMatViewQueues();
            assertSqlCursors("SELECT ts, count() c, sum(x) sx FROM t SAMPLE BY 1d", "mv");
        });
    }

    @Test
    public void testInAllInRowExpiryPolicy() throws Exception {
        assertMemoryLeak(() -> {
            createT();
            // A row expires when the policy's predicate holds for it, which IN ALL does for every
            // row and NOT IN ALL for none. A read keeps the rows for which the predicate is not TRUE.
            execute("CREATE MATERIALIZED VIEW mv_all AS (SELECT * FROM t) EXPIRE ROWS WHEN s IN ALL");
            execute("CREATE MATERIALIZED VIEW mv_none AS (SELECT * FROM t) EXPIRE ROWS WHEN s NOT IN ALL");
            execute("CREATE MATERIALIZED VIEW mv_some AS (SELECT * FROM t) EXPIRE ROWS WHEN x > 1 AND s IN ALL");
            execute("CREATE MATERIALIZED VIEW mv_ref AS (SELECT * FROM t) EXPIRE ROWS WHEN x > 1");
            drainWalAndMatViewQueues();
            assertSqlCursors("SELECT * FROM t WHERE false", "SELECT * FROM mv_all");
            assertSqlCursors("SELECT * FROM t", "SELECT * FROM mv_none");
            // x > 1 is not TRUE for the NULL x, so that row stays
            assertQuery("SELECT * FROM mv_some")
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns("""
                            s\tx\tts
                            a\t1\t2024-01-01T00:00:00.000000Z
                            \tnull\t2024-01-04T00:00:00.000000Z
                            """);
            assertSqlCursors("SELECT * FROM mv_ref", "SELECT * FROM mv_some");
        });
    }

    @Test
    public void testInAllInSelectList() throws Exception {
        assertMemoryLeak(() -> {
            createT();
            assertQuery("SELECT s, x IN ALL a, x NOT IN ALL b, NOT (s IN ALL) c, (x IN ALL) = (s IN ALL) d FROM t")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            s\ta\tb\tc\td
                            a\ttrue\tfalse\tfalse\ttrue
                            b\ttrue\tfalse\tfalse\ttrue
                            a\ttrue\tfalse\tfalse\ttrue
                            \ttrue\tfalse\tfalse\ttrue
                            """);
            assertQuery("SELECT x, CASE WHEN s IN ALL THEN 'yes' ELSE 'no' END c FROM t")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            x\tc
                            1\tyes
                            2\tyes
                            3\tyes
                            null\tyes
                            """);
            // a key that is TRUE for every row makes one group
            assertQuery("SELECT s IN ALL k, count() FROM t")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            k\tcount
                            true\t4
                            """);
            assertQuery("SELECT x FROM t ORDER BY s IN ALL, x DESC")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            x
                            3
                            2
                            1
                            null
                            """);
            // one window partition, which counts every row
            assertQuery("SELECT x, count() OVER (PARTITION BY s IN ALL) c FROM t")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            x\tc
                            1\t4
                            2\t4
                            3\t4
                            null\t4
                            """);
            assertQuery("SELECT x, count() OVER w c FROM t WINDOW w AS (PARTITION BY x IN ALL)")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            x\tc
                            1\t4
                            2\t4
                            3\t4
                            null\t4
                            """);
            // a frame bound of (1 IN ALL)::INT is one row
            assertQuery("SELECT x, sum(x) OVER (ORDER BY ts ROWS BETWEEN (1 IN ALL)::INT PRECEDING AND CURRENT ROW) s FROM t")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            x\ts
                            1\t1.0
                            2\t3.0
                            3\t5.0
                            null\t3.0
                            """);
            // the generated name is that of an IN
            assertQuery("SELECT x IN ALL, x IN (1) FROM t")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            column\tcolumn1
                            true\ttrue
                            true\tfalse
                            true\tfalse
                            true\tfalse
                            """);
        });
    }

    @Test
    public void testInAllInSubQueriesAndSetOperations() throws Exception {
        assertMemoryLeak(() -> {
            createT();
            createB();
            assertFoldsTo("SELECT * FROM (SELECT * FROM t)", "SELECT * FROM (SELECT * FROM t WHERE s IN ALL) WHERE x IN ALL");
            assertFoldsTo(
                    "SELECT * FROM (SELECT * FROM t WHERE x > 1) WHERE x < 3",
                    "SELECT * FROM (SELECT * FROM t WHERE x > 1 AND s IN ALL) WHERE x < 3 AND x IN ALL"
            );
            assertFoldsTo(
                    "WITH c AS (SELECT * FROM t) SELECT * FROM c",
                    "WITH c AS (SELECT * FROM t WHERE s IN ALL) SELECT * FROM c WHERE x IN ALL"
            );
            // a CTE read twice
            assertFoldsTo(
                    "WITH c AS (SELECT s, x FROM t) SELECT c1.x, c2.s FROM c c1 JOIN c c2 ON c1.x = c2.x",
                    "WITH c AS (SELECT s, x FROM t WHERE s IN ALL) SELECT c1.x, c2.s FROM c c1 JOIN c c2 ON c1.x = c2.x WHERE c2.s IN ALL"
            );
            // the result of a set operation has no order of its own
            assertFoldsTo(
                    "SELECT x FROM t UNION SELECT x FROM t WHERE false ORDER BY x",
                    "SELECT x FROM t WHERE s IN ALL UNION SELECT x FROM t WHERE x NOT IN ALL ORDER BY x"
            );
            assertFoldsTo(
                    "SELECT x FROM t EXCEPT SELECT x FROM t WHERE x > 2 ORDER BY x",
                    "SELECT x FROM t WHERE s IN ALL EXCEPT SELECT x FROM t WHERE x > 2 AND s IN ALL ORDER BY x"
            );
            assertFoldsTo(
                    "SELECT x FROM t INTERSECT SELECT x FROM t WHERE x > 2 ORDER BY x",
                    "SELECT x FROM t INTERSECT SELECT x FROM t WHERE s IN ALL AND x > 2 ORDER BY x"
            );
            assertFoldsTo("SELECT * FROM t WHERE s IN (SELECT s FROM t)", "SELECT * FROM t WHERE s IN (SELECT s FROM t WHERE x IN ALL)");
            // a sub-query that is the tested value goes with the predicate
            assertFoldsTo("SELECT * FROM t", "SELECT * FROM t WHERE (SELECT max(x) FROM t) IN ALL");
            assertFoldsTo("SELECT * FROM t ORDER BY ts LIMIT -2", "SELECT * FROM t WHERE s IN ALL ORDER BY ts LIMIT -2");
            assertFoldsTo("SELECT * FROM t ORDER BY x DESC LIMIT 2", "SELECT * FROM t WHERE s IN ALL ORDER BY x DESC LIMIT 2");
            assertFoldsTo("SELECT ts, count() FROM t SAMPLE BY 2d", "SELECT ts, count() FROM t WHERE s IN ALL SAMPLE BY 2d");
            assertFoldsTo("SELECT s, count() FROM t ORDER BY s", "SELECT s, count() FROM t WHERE x IN ALL ORDER BY s");
            assertFoldsTo("SELECT DISTINCT s FROM t ORDER BY s", "SELECT DISTINCT s FROM t WHERE x IN ALL ORDER BY s");
            assertFoldsTo(
                    "SELECT DISTINCT x, count() OVER () c FROM t ORDER BY x",
                    "SELECT DISTINCT x, count() OVER () c FROM t WHERE s IN ALL ORDER BY x"
            );
            // the left side of a LATERAL join, which its decorrelation reads twice, the second time
            // through a model it shares
            assertFoldsTo(
                    "SELECT o.ts, o.x, l.v FROM (SELECT * FROM t) o CROSS JOIN LATERAL (SELECT y + o.x v FROM b LIMIT 1) l ORDER BY o.ts",
                    "SELECT o.ts, o.x, l.v FROM (SELECT * FROM t WHERE x IN ALL) o CROSS JOIN LATERAL (SELECT y + o.x v FROM b WHERE s IN ALL LIMIT 1) l ORDER BY o.ts"
            );
            assertFoldsTo(
                    "SELECT o.ts, o.x, l.x lx FROM (SELECT * FROM t) o CROSS JOIN LATERAL (SELECT x FROM t WHERE s = o.s) l ORDER BY o.ts, lx",
                    "SELECT o.ts, o.x, l.x lx FROM (SELECT * FROM t WHERE x IN ALL) o CROSS JOIN LATERAL (SELECT x FROM t WHERE s = o.s AND x IN ALL) l ORDER BY o.ts, lx"
            );
            assertFoldsTo(
                    "SELECT x, row_number() OVER (ORDER BY ts) FROM t",
                    "SELECT x, row_number() OVER (ORDER BY ts) FROM t WHERE s IN ALL"
            );
        });
    }

    @Test
    public void testInAllLatestOn() throws Exception {
        assertMemoryLeak(() -> {
            createT();
            // LATEST ON plans a filter of its own, which a filter that tests nothing would still get.
            assertFoldsTo("SELECT * FROM t LATEST ON ts PARTITION BY s", "SELECT * FROM t WHERE x IN ALL LATEST ON ts PARTITION BY s");
            assertFoldsTo(
                    "SELECT * FROM t WHERE ts >= '2024-01-02' LATEST ON ts PARTITION BY s",
                    "SELECT * FROM t WHERE ts >= '2024-01-02' AND s IN ALL AND x IN ALL LATEST ON ts PARTITION BY s"
            );
            // A filter over a LATEST ON sub-query that selects its keys can move inside it, unless
            // another predicate stays with it.
            assertFoldsTo(
                    "SELECT * FROM (SELECT * FROM t LATEST ON ts PARTITION BY s) WHERE s IN ('a')",
                    "SELECT * FROM (SELECT * FROM t LATEST ON ts PARTITION BY s) WHERE s IN ('a') AND x IN ALL"
            );
            // A pass-through layer with no filter lets LATEST ON read the table directly.
            assertFoldsTo(
                    "SELECT * FROM (SELECT * FROM t) LATEST ON ts PARTITION BY s",
                    "SELECT * FROM (SELECT * FROM t WHERE x IN ALL) LATEST ON ts PARTITION BY s"
            );
        });
    }

    @Test
    public void testInAllMissingColumn() throws Exception {
        assertMemoryLeak(() -> {
            createT();
            createB();
            // The predicate goes, but the column it names still has to exist, wherever it sits.
            assertQuery("SELECT * FROM t WHERE nosuch IN ALL").noLeakCheck().fails(22, "Invalid column: nosuch");
            assertQuery("SELECT * FROM t WHERE nosuch NOT IN ALL").noLeakCheck().fails(22, "Invalid column: nosuch");
            assertQuery("SELECT * FROM t WHERE x > 1 OR nosuch IN ALL").noLeakCheck().fails(31, "Invalid column: nosuch");
            assertQuery("SELECT * FROM t WHERE x NOT IN ALL AND nosuch = 1").noLeakCheck().fails(39, "Invalid column: nosuch");
            assertQuery("SELECT * FROM t WHERE (nosuch = 1 OR s IN ALL) AND x > 1").noLeakCheck().fails(23, "Invalid column: nosuch");
            assertQuery("SELECT nosuch IN ALL FROM t").noLeakCheck().fails(7, "Invalid column: nosuch");
            assertQuery("SELECT * FROM t WHERE z.x IN ALL").noLeakCheck().fails(22, "Invalid table name or alias");
            assertQuery("SELECT * FROM t JOIN b ON t.s = b.s AND b.nosuch IN ALL").noLeakCheck().fails(40, "Invalid column: b.nosuch");
            assertQuery("SELECT * FROM t JOIN b ON b.nosuch IN ALL").noLeakCheck().fails(26, "Invalid column: b.nosuch");
            assertQuery("SELECT * FROM t LEFT JOIN b ON b.nosuch NOT IN ALL").noLeakCheck().fails(31, "Invalid column: nosuch");
            assertQuery("SELECT * FROM t JOIN b ON t.s = b.s WHERE s IN ALL").noLeakCheck().fails(42, "Ambiguous column [name=s]");
            assertQuery("DECLARE @x := ALL SELECT * FROM t WHERE nosuch IN @x").noLeakCheck().fails(40, "Invalid column: nosuch");
            assertQuery("SELECT * FROM (SELECT x FROM t) WHERE s IN ALL").noLeakCheck().fails(38, "Invalid column: s");
            assertQuery("CREATE VIEW v AS (DECLARE OVERRIDABLE @x := ALL SELECT * FROM t WHERE nosuch IN @x)")
                    .noLeakCheck()
                    .fails(70, "Invalid column: nosuch");
        });
    }

    @Test
    public void testInAllNamesColumnAfterItsSql() throws Exception {
        // The server's default names a column after its expression, and the expression of IN ALL
        // reads as the SQL that wrote it, not as the function the parser writes for it.
        setProperty(PropertyKey.CAIRO_SQL_COLUMN_ALIAS_EXPRESSION_ENABLED, "true");
        assertMemoryLeak(() -> {
            createT();
            assertQuery("SELECT x IN ALL, (x + 1) IN ALL, x NOT IN ALL FROM t LIMIT 1")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            x in all\t(x + 1) in all\tnot(x in all)
                            true\ttrue\tfalse
                            """);
        });
    }

    @Test
    public void testInAllNotCallableByName() throws Exception {
        assertMemoryLeak(() -> {
            // The function the parser writes for IN ALL has a name the lexer splits, so no SQL
            // calls it, and the function list leaves it out.
            assertQuery("SELECT \"in:all\"(1)").noLeakCheck().fails(7, "unknown function name: \"in:all\"(INT)");
            assertQuery("SELECT count() FROM functions() WHERE name = 'in:all'")
                    .noLeakCheck()
                    .expectSize()
                    .noRandomAccess()
                    .returns("""
                            count
                            0
                            """);
        });
    }

    @Test
    public void testInAllOnIndexedSymbol() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE ti (s SYMBOL INDEX, x INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO ti SELECT CASE WHEN x % 3 = 0 THEN 'a' ELSE 'b' END, x::INT, (x * 3_600_000_000)::TIMESTAMP FROM long_sequence(100)");
            drainWalQueue();
            // IN ALL takes no index scan, and leaves the one another predicate takes.
            assertFoldsTo("SELECT * FROM ti", "SELECT * FROM ti WHERE s IN ALL");
            assertFoldsTo("SELECT * FROM ti WHERE s = 'a'", "SELECT * FROM ti WHERE s IN ALL AND s = 'a'");
            assertFoldsTo("SELECT * FROM ti WHERE s IN ('a', 'b') AND x > 50", "SELECT * FROM ti WHERE s IN ('a', 'b') AND x > 50 AND s IN ALL");
            assertFoldsTo("SELECT * FROM ti LATEST ON ts PARTITION BY s", "SELECT * FROM ti WHERE s IN ALL LATEST ON ts PARTITION BY s");
        });
    }

    @Test
    public void testInAllUpdate() throws Exception {
        assertMemoryLeak(() -> {
            // non-WAL and WAL tables
            execute("CREATE TABLE u (s SYMBOL, x INT)");
            execute("INSERT INTO u VALUES ('a', 1), ('b', 2), (NULL, NULL)");
            createT();
            execute("UPDATE u SET x = 0 WHERE s NOT IN ALL");
            execute("UPDATE t SET x = 0 WHERE s NOT IN ALL");
            drainWalQueue();
            assertQuery("SELECT x FROM u").noLeakCheck().expectSize().returns("x\n1\n2\nnull\n");
            assertQuery("SELECT x FROM t").noLeakCheck().expectSize().returns("x\n1\n2\n3\nnull\n");
            execute("UPDATE u SET x = 9 WHERE s IN ALL");
            execute("UPDATE t SET x = 9 WHERE s IN ALL");
            drainWalQueue();
            assertQuery("SELECT x FROM u").noLeakCheck().expectSize().returns("x\n9\n9\n9\n");
            assertQuery("SELECT x FROM t").noLeakCheck().expectSize().returns("x\n9\n9\n9\n9\n");
            execute("INSERT INTO u SELECT s, x + 1 FROM t WHERE s IN ALL AND x IN ALL");
            assertQuery("SELECT count() FROM u WHERE x = 10").noLeakCheck().noRandomAccess().expectSize().returns("count\n4\n");
        });
    }

    @Test
    public void testInAllWithBindVariables() throws Exception {
        assertMemoryLeak(() -> {
            createT();
            // a bind variable of any type, and one nothing types, is a value IN ALL holds for
            bindVariableService.clear();
            bindVariableService.setStr(0, "a");
            bindVariableService.setLong(1, 42);
            bindVariableService.setStr(2, null);
            assertQuery("SELECT $1 IN ALL a, $2 IN ALL b, $3 IN ALL c, $4 IN ALL d")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            a\tb\tc\td
                            true\ttrue\ttrue\ttrue
                            """);
            bindVariableService.clear();
            bindVariableService.setInt(0, 1);
            final String sql = "SELECT * FROM t WHERE x > $1 AND s IN ALL AND $2 IN ALL";
            assertQuery(sql)
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns("""
                            s\tx\tts
                            b\t2\t2024-01-02T00:00:00.000000Z
                            a\t3\t2024-01-03T00:00:00.000000Z
                            """);
            bindVariableService.setInt(0, 2);
            assertQuery(sql)
                    .noLeakCheck()
                    .timestamp("ts")
                    .returns("""
                            s\tx\tts
                            a\t3\t2024-01-03T00:00:00.000000Z
                            """);
        });
    }

    @Test
    public void testInAllWithJitDisabled() throws Exception {
        assertMemoryLeak(() -> {
            createT();
            // The filter left is compiled as the query writes it, with the JIT or without it.
            final int jitMode = sqlExecutionContext.getJitMode();
            try {
                sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_DISABLED);
                assertFoldsTo("SELECT * FROM t WHERE x > 1", "SELECT * FROM t WHERE x > 1 AND s IN ALL");
                assertFoldsTo("SELECT * FROM t", "SELECT * FROM t WHERE x > 1 OR s IN ALL");
                sqlExecutionContext.setJitMode(SqlJitMode.JIT_MODE_ENABLED);
                assertFoldsTo("SELECT * FROM t WHERE x > 1", "SELECT * FROM t WHERE x > 1 AND s IN ALL");
                assertFoldsTo("SELECT * FROM t", "SELECT * FROM t WHERE x > 1 OR s IN ALL");
            } finally {
                sqlExecutionContext.setJitMode(jitMode);
            }
        });
    }

    @Test
    public void testInAllWrittenOutInModel() throws Exception {
        assertMemoryLeak(() -> {
            createT();
            // The parsed model prints an IN ALL predicate as the SQL that wrote it rather than the internal function name.
            try (SqlCompiler compiler = engine.getSqlCompiler()) {
                final ExecutionModel model = compiler.generateExecutionModel(
                        "SELECT s, x IN ALL a, (x + 1) IN ALL b, abs(x) c FROM t WHERE x > 1 AND s IN ALL",
                        sqlExecutionContext
                );
                final StringSink modelSink = new StringSink();
                ((Sinkable) model).toSink(modelSink);
                TestUtils.assertEquals(
                        "select-choose s, x in all a, (x + 1) in all b, abs(x) c from (t where x > 1 and s in all)",
                        modelSink
                );
            }
        });
    }

    @Test
    public void testViewAllDefaultIsCheckedAsAListDefault() throws Exception {
        assertMemoryLeak(() -> {
            createT();
            // ALL makes `p OR x IN @x` TRUE, and the plan of the view's own SELECT folds p out, but a read that
            // sets a list for @x compiles p. So the view statements compile p, and refuse a view whose p does not
            // compile, as they refuse the view with a list default.
            assertQuery("CREATE VIEW v AS (DECLARE OVERRIDABLE @x := ALL SELECT * FROM t WHERE s IN ('a', s) OR x IN @x)")
                    .noLeakCheck()
                    .fails(81, "constant expected");
            assertQuery("CREATE VIEW v AS (DECLARE OVERRIDABLE @x := (1, 2) SELECT * FROM t WHERE s IN ('a', s) OR x IN @x)")
                    .noLeakCheck()
                    .fails(84, "constant expected");
            // NOT IN ALL makes an AND FALSE
            assertQuery("CREATE VIEW v AS (DECLARE OVERRIDABLE @x := ALL SELECT * FROM t WHERE s IN ('a', s) AND x NOT IN @x)")
                    .noLeakCheck()
                    .fails(81, "constant expected");
            // and the tested value is compiled as well
            assertQuery("CREATE VIEW v AS (DECLARE OVERRIDABLE @x := ALL SELECT * FROM t WHERE nosuch_fn(x) IN @x)")
                    .noLeakCheck()
                    .fails(70, "unknown function name: nosuch_fn(INT)");
            Assert.assertNull(engine.getTableTokenIfExists("v"));

            // ALTER VIEW and CREATE OR REPLACE VIEW refuse it as well, and the view keeps the definition it has
            execute("CREATE VIEW v AS (DECLARE OVERRIDABLE @x := ALL SELECT * FROM t WHERE x > 1 OR s IN @x)");
            drainWalAndViewQueues();
            assertQuery("ALTER VIEW v AS DECLARE OVERRIDABLE @x := ALL SELECT * FROM t WHERE s IN ('a', s) OR x IN @x")
                    .noLeakCheck()
                    .fails(79, "constant expected");
            assertQuery("CREATE OR REPLACE VIEW v AS DECLARE OVERRIDABLE @x := ALL SELECT * FROM t WHERE s IN ('a', s) OR x IN @x")
                    .noLeakCheck()
                    .fails(91, "constant expected");
            drainWalAndViewQueues();
            assertSqlCursors("SELECT * FROM t", "SELECT * FROM v");
            assertSqlCursors("SELECT * FROM t WHERE x > 1 OR s IN ('b')", "DECLARE @x := ('b',) SELECT * FROM v");
        });
    }

    @Test
    public void testViewParameterDefaultsToAll() throws Exception {
        assertMemoryLeak(() -> {
            execute(ORDERS_DDL);
            execute(ORDERS_ROWS);
            drainWalQueue();
            // The blotter of the open orders a desk works with: each filter of the view is a list
            // parameter whose default, ALL, filters nothing.
            execute("""
                    CREATE VIEW orders_blotter AS (
                    DECLARE OVERRIDABLE @from := timestamp_floor('d', now()),
                    OVERRIDABLE @clients := ALL,
                    OVERRIDABLE @accounts := ALL,
                    OVERRIDABLE @instruments := ALL,
                    OVERRIDABLE @exchanges := ALL,
                    OVERRIDABLE @statuses := ALL
                    SELECT * FROM (
                    SELECT TransactTime, BTCSOrderID, ClientID, AccountId, ExDestination,
                    BTCSInstrumentID,
                    Side, OrdType, OrdStatus, Price, OrderQty, CumQty, LeavesQty
                    FROM orders
                    WHERE TransactTime >= @from
                    AND ClientID IN @clients
                    AND AccountId IN @accounts
                    AND BTCSInstrumentID IN @instruments
                    LATEST ON TransactTime PARTITION BY BTCSOrderID
                    )
                    WHERE ExDestination IN @exchanges
                    AND OrdStatus IN @statuses
                    )""");
            // The same blotter the way it had to be written before ALL: the list ('*',) stands for
            // every value, and every filter tests for it first.
            execute("""
                    CREATE VIEW orders_blotter_star AS (
                    DECLARE OVERRIDABLE @from := timestamp_floor('d', now()),
                    OVERRIDABLE @clients := ('*',),
                    OVERRIDABLE @accounts := ('*',),
                    OVERRIDABLE @instruments := ('*',),
                    OVERRIDABLE @exchanges := ('*',),
                    OVERRIDABLE @statuses := ('*',)
                    SELECT * FROM (
                    SELECT TransactTime, BTCSOrderID, ClientID, AccountId, ExDestination,
                    BTCSInstrumentID,
                    Side, OrdType, OrdStatus, Price, OrderQty, CumQty, LeavesQty
                    FROM orders
                    WHERE TransactTime >= @from
                    AND ('*' IN @clients OR ClientID IN @clients)
                    AND ('*' IN @accounts OR AccountId IN @accounts)
                    AND ('*' IN @instruments OR BTCSInstrumentID IN @instruments)
                    LATEST ON TransactTime PARTITION BY BTCSOrderID
                    )
                    WHERE ('*' IN @exchanges OR ExDestination IN @exchanges)
                    AND ('*' IN @statuses OR OrdStatus IN @statuses)
                    )""");
            drainWalAndViewQueues();
            setBlotterClock();
            try {
                // Every order's latest state since the start of the day.
                assertQuery("SELECT TransactTime, BTCSOrderID, ClientID, OrdStatus FROM orders_blotter ORDER BY TransactTime DESC LIMIT 500")
                        .noLeakCheck()
                        .expectSize()
                        .timestampDesc("TransactTime")
                        .returns("""
                                TransactTime\tBTCSOrderID\tClientID\tOrdStatus
                                2024-01-02T11:45:00.000000Z\tO5\tCL2\tNEW
                                2024-01-02T11:30:00.000000Z\tO4\tCL0\tCANCELED
                                2024-01-02T10:30:00.000000Z\tO3\tCL0\tNEW
                                2024-01-02T10:00:00.000000Z\tO2\tCL1\tFILLED
                                2024-01-02T09:00:00.000000Z\tO1\tCL0\tPARTIALLY_FILLED
                                """);
                // The open orders of one client: the latest state of each of its orders, of which
                // the canceled O4 is not open.
                assertQuery("""
                        DECLARE @clients := ('CL0',), @statuses := ('NEW', 'PARTIALLY_FILLED')
                        SELECT TransactTime, BTCSOrderID, ClientID, OrdStatus FROM orders_blotter ORDER BY TransactTime DESC LIMIT 500""")
                        .noLeakCheck()
                        .expectSize()
                        .timestampDesc("TransactTime")
                        .returns("""
                                TransactTime\tBTCSOrderID\tClientID\tOrdStatus
                                2024-01-02T10:30:00.000000Z\tO3\tCL0\tNEW
                                2024-01-02T09:00:00.000000Z\tO1\tCL0\tPARTIALLY_FILLED
                                """);
                // A caller can set ALL as well, and a single value.
                assertQuery("""
                        DECLARE @clients := ALL, @exchanges := 'EX2'
                        SELECT TransactTime, BTCSOrderID, ExDestination FROM orders_blotter ORDER BY TransactTime DESC""")
                        .noLeakCheck()
                        .timestampDesc("TransactTime")
                        .returns("""
                                TransactTime\tBTCSOrderID\tExDestination
                                2024-01-02T10:30:00.000000Z\tO3\tEX2
                                2024-01-02T10:00:00.000000Z\tO2\tEX2
                                """);

                // Both blotters return the same rows for any setting of the parameters.
                final String[] settings = {
                        "",
                        "DECLARE @clients := ('CL0',), @statuses := ('NEW', 'PARTIALLY_FILLED') ",
                        "DECLARE @from := '2024-01-01', @accounts := ('ACC0', 'ACC2') ",
                        "DECLARE @instruments := ('INS2',), @exchanges := ('EX1', 'EX2') ",
                        "DECLARE @clients := ('CL1', 'CL2'), @accounts := ('ACC1',), @statuses := ('FILLED',) ",
                };
                for (String setting : settings) {
                    assertSqlCursors(
                            setting + "SELECT * FROM orders_blotter_star ORDER BY TransactTime DESC LIMIT 500",
                            setting + "SELECT * FROM orders_blotter ORDER BY TransactTime DESC LIMIT 500"
                    );
                }

                // By default the blotter plans as the query with no filter but the time range:
                // ALL leaves nothing of the filters it stands for.
                assertFoldsTo(
                        """
                                SELECT * FROM (
                                SELECT TransactTime, BTCSOrderID, ClientID, AccountId, ExDestination, BTCSInstrumentID,
                                Side, OrdType, OrdStatus, Price, OrderQty, CumQty, LeavesQty
                                FROM orders
                                WHERE TransactTime >= timestamp_floor('d', now())
                                LATEST ON TransactTime PARTITION BY BTCSOrderID
                                ) ORDER BY TransactTime DESC LIMIT 500""",
                        "SELECT * FROM orders_blotter ORDER BY TransactTime DESC LIMIT 500"
                );
            } finally {
                setCurrentMicros(-1);
            }
        });
    }

    @Test
    public void testCreateViewPreservesImplicitDesignatedTimestampWithInAll() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE ts_left (ts TIMESTAMP, k SYMBOL, flag BOOLEAN, s STRING, b LONG, a LONG) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE ts_right (ts TIMESTAMP, k SYMBOL, c LONG) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO ts_left VALUES
                        ('2024-01-01T00:00:01.000000Z', 'k1', true, 's1', 1, 10),
                        ('2024-01-01T00:00:02.000000Z', 'k2', false, 's2', 2, 20)""");
            execute("""
                    INSERT INTO ts_right VALUES
                        ('2024-01-01T00:00:01.000000Z', 'k1', 100),
                        ('2024-01-01T00:00:02.000000Z', 'k2', 200)""");
            drainWalQueue();

            // (flag AND (b IN ALL OR a > 0)) folds to ColumnExpression(flag) carrying inAllFoldedColumns,
            // while omitting ts from the subquery's explicit SELECT list. BindContext.retainImplicitTimestamp
            // must still retain the implicit designated timestamp so ASOF, LT, SPLICE, and SAMPLE BY compile
            // and execute cleanly inside CREATE VIEW.
            final String sub = "(SELECT k, (flag AND (b IN ALL OR a > 0)) AS f, replace(s, CASE WHEN b IN @b THEN '' ELSE 'z' END, cast(a AS STRING)) AS s FROM ts_left)";
            execute("CREATE VIEW v_asof_ts AS (DECLARE OVERRIDABLE @b := ALL SELECT l.k, l.f, l.s, r.c FROM " + sub + " l ASOF JOIN ts_right r ON (k))");
            execute("CREATE VIEW v_lt_ts AS (DECLARE OVERRIDABLE @b := ALL SELECT l.k, l.f, l.s, r.c FROM " + sub + " l LT JOIN ts_right r ON (k))");
            execute("CREATE VIEW v_splice_ts AS (DECLARE OVERRIDABLE @b := ALL SELECT l.k, l.f, l.s, r.c FROM " + sub + " l SPLICE JOIN ts_right r ON (k))");
            execute("CREATE VIEW v_sample_ts AS (DECLARE OVERRIDABLE @b := ALL SELECT k, count() AS cnt FROM " + sub + " SAMPLE BY 1s)");
            drainWalAndViewQueues();

            assertQuery("SELECT * FROM v_asof_ts").noLeakCheck().noRandomAccess().expectSize().returns("""
                    k\tf\ts\tc
                    k1\ttrue\ts1\t100
                    k2\tfalse\ts2\t200
                    """);
            assertQuery("SELECT * FROM v_lt_ts").noLeakCheck().noRandomAccess().expectSize().returns("""
                    k\tf\ts\tc
                    k1\ttrue\ts1\tnull
                    k2\tfalse\ts2\tnull
                    """);
            assertQuery("SELECT * FROM v_splice_ts").noLeakCheck().noRandomAccess().returns("""
                    k\tf\ts\tc
                    k1\ttrue\ts1\t100
                    k2\tfalse\ts2\t200
                    """);
            assertQuery("SELECT * FROM v_sample_ts").noLeakCheck().noRandomAccess().returns("""
                    k\tcnt
                    k1\t1
                    k2\t1
                    """);
        });
    }

    @Test
    public void testInAllWithConstantSlotFactories() throws Exception {
        assertMemoryLeak(() -> {
            createT();
            // Constant-slot factories (!~(Ss), !~(Øs), timestamp_shuffle(nn), make_geohash(DDi))
            // must not throw ClassCastException when FunctionBinder probes IN ALL-folded NULL/constant arguments
            // during CREATE VIEW compilation.
            execute("""
                    CREATE VIEW v_const_slot_not_match_str AS (
                        DECLARE OVERRIDABLE @s := ALL
                        SELECT x FROM t WHERE cast(s AS STRING) !~ (CASE WHEN s IN @s THEN NULL::STRING ELSE 'b' END) OR x = 1
                    )""");
            execute("""
                    CREATE VIEW v_const_slot_not_match_varchar AS (
                        DECLARE OVERRIDABLE @s := ALL
                        SELECT x FROM t WHERE cast(s AS VARCHAR) !~ (CASE WHEN s IN @s THEN NULL::STRING ELSE 'b' END) OR x = 1
                    )""");
            execute("""
                    CREATE VIEW v_const_slot_ts_shuffle AS (
                        DECLARE OVERRIDABLE @s := ALL
                        SELECT x, timestamp_shuffle(
                            CASE WHEN s IN @s THEN NULL::TIMESTAMP ELSE '2024-01-01T00:00:01.000000Z'::TIMESTAMP END,
                            '2024-01-01T00:00:02.000000Z'::TIMESTAMP
                        ) IS NULL AS is_null FROM t
                    )""");
            execute("""
                    CREATE VIEW v_const_slot_geohash AS (
                        DECLARE OVERRIDABLE @s := ALL
                        SELECT x, make_geohash(0.0, 0.0, CASE WHEN s IN @s THEN 5 ELSE 10 END) IS NOT NULL AS ok FROM t
                    )""");
            drainWalAndViewQueues();

            assertSqlCursors("SELECT x FROM t WHERE cast(s AS STRING) !~ NULL::STRING OR x = 1", "SELECT * FROM v_const_slot_not_match_str");
            assertSqlCursors("SELECT x FROM t WHERE cast(s AS VARCHAR) !~ NULL::STRING OR x = 1", "SELECT * FROM v_const_slot_not_match_varchar");
            assertQuery("SELECT count() FROM v_const_slot_ts_shuffle WHERE is_null").noLeakCheck().noRandomAccess().expectSize().returns("""
                    count
                    4
                    """);
            assertQuery("SELECT count() FROM v_const_slot_geohash WHERE ok").noLeakCheck().noRandomAccess().expectSize().returns("""
                    count
                    4
                    """);

            // Table functions in SELECT list must reject row columns even inside IN ALL / IN @x (matching list defaults).
            assertQuery("""
                    CREATE VIEW v_bad_cursor_list AS (
                        DECLARE OVERRIDABLE @x := (1, 2)
                        SELECT table_partitions(CASE WHEN x IN @x THEN 't' ELSE 't' END) FROM t
                    )""").noLeakCheck().failsWith("constant expected");
            assertQuery("""
                    CREATE VIEW v_bad_cursor_all AS (
                        DECLARE OVERRIDABLE @x := ALL
                        SELECT table_partitions(CASE WHEN x IN @x THEN 't' ELSE 't' END) FROM t
                    )""").noLeakCheck().failsWith("constant expected");
            assertQuery("SELECT table_partitions(CASE WHEN x IN ALL THEN 't' ELSE 't' END) FROM t")
                    .noLeakCheck().failsWith("constant expected");
        });
    }

    @Test
    public void testViewWithFixedAll() throws Exception {
        assertMemoryLeak(() -> {
            createT();
            // A variable the view does not declare OVERRIDABLE keeps its ALL whatever a caller
            // declares under its name.
            execute("CREATE VIEW v_fixed AS (DECLARE @x := ALL SELECT * FROM t WHERE s IN @x)");
            execute("CREATE VIEW v_open AS (DECLARE OVERRIDABLE @x := ALL SELECT * FROM t WHERE s IN @x)");
            drainWalAndViewQueues();
            assertFoldsTo("SELECT * FROM t", "SELECT * FROM v_fixed");
            assertFoldsTo("SELECT * FROM t", "SELECT * FROM v_open");
            assertQuery("DECLARE @x := ('a',) SELECT * FROM v_fixed").noLeakCheck().fails(11, "variable is not overridable: @x");
            assertSqlCursors("SELECT * FROM t WHERE s IN ('a')", "DECLARE @x := ('a',) SELECT * FROM v_open");
            assertSqlCursors("SELECT * FROM t WHERE s IN ('b')", "DECLARE @x := 'b' SELECT * FROM v_open");
            assertSqlCursors("SELECT * FROM t", "DECLARE @x := ALL SELECT * FROM v_open");
            // and the default of a view a caller sets ALL for goes as well
            execute("CREATE VIEW v_list AS (DECLARE OVERRIDABLE @x := ('a',) SELECT * FROM t WHERE s IN @x)");
            drainWalAndViewQueues();
            assertFoldsTo("SELECT * FROM t", "DECLARE @x := ALL SELECT * FROM v_list");
        });
    }

    private static void appendRandomFilter(Rnd rnd, int depth, StringSink actual, StringSink reference) {
        final int pick = depth == 0 ? rnd.nextInt(6) : rnd.nextInt(9);
        switch (pick) {
            case 0 -> {
                // a predicate that tests rows, NULL included
                final String predicate = switch (rnd.nextInt(5)) {
                    case 0 -> "x > 1";
                    case 1 -> "x < 3";
                    case 2 -> "s = 'a'";
                    case 3 -> "x IS NULL";
                    default -> "s IN ('b', 'c')";
                };
                actual.put(predicate);
                reference.put(predicate);
            }
            case 1 -> {
                actual.put(switch (rnd.nextInt(3)) {
                    case 0 -> "s IN ALL";
                    case 1 -> "s IN (ALL)";
                    default -> "x + 1 IN ALL";
                });
                reference.put("true");
            }
            case 2 -> {
                actual.put(rnd.nextBoolean() ? "x NOT IN ALL" : "NOT (s IN ALL)");
                reference.put("false");
            }
            case 3 -> {
                actual.put(rnd.nextBoolean() ? "s IN @all" : "x IN (@all)");
                reference.put("true");
            }
            case 4 -> {
                actual.put("s NOT IN @all");
                reference.put("false");
            }
            case 5 -> {
                final String constant = rnd.nextBoolean() ? "true" : "false";
                actual.put(constant);
                reference.put(constant);
            }
            case 6 -> {
                actual.put("NOT (");
                reference.put("NOT (");
                appendRandomFilter(rnd, depth - 1, actual, reference);
                actual.put(')');
                reference.put(')');
            }
            default -> {
                final String operator = pick == 7 ? " AND " : " OR ";
                actual.put('(');
                reference.put('(');
                appendRandomFilter(rnd, depth - 1, actual, reference);
                actual.put(operator);
                reference.put(operator);
                appendRandomFilter(rnd, depth - 1, actual, reference);
                actual.put(')');
                reference.put(')');
            }
        }
    }

    // Asserts that the query plans and returns rows as the reference does: the query written
    // without the predicates the optimiser folds away.
    private static void assertFoldsTo(String reference, String query) throws Exception {
        final StringSink referencePlan = new StringSink();
        printSql("EXPLAIN " + reference, referencePlan);
        final StringSink queryPlan = new StringSink();
        printSql("EXPLAIN " + query, queryPlan);
        TestUtils.assertEquals(referencePlan, queryPlan);
        assertSqlCursors(reference, query);
    }

    private static void createB() throws Exception {
        execute(B_DDL);
        execute(B_ROWS);
        drainWalQueue();
    }

    private static void createT() throws Exception {
        execute(T_DDL);
        execute(T_ROWS);
        drainWalQueue();
    }

    // The blotter starts from the day now() is in.
    private static void setBlotterClock() throws Exception {
        setCurrentMicros(MicrosFormatUtils.parseTimestamp("2024-01-02T12:00:00.000000Z"));
    }
}
