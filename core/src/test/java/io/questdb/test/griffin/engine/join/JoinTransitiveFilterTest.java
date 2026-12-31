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

import io.questdb.cairo.security.AllowAllSecurityContext;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.std.str.Utf8String;
import io.questdb.test.AbstractCairoTest;
import org.junit.Assert;
import org.junit.Test;

/**
 * The optimiser copies a {@code column = constant} predicate across an equi-join key onto the other
 * column of the key, so that both inputs drop rows before the join. The copy must drop only the rows
 * that the original predicate and the join key drop anyway, and must not fail on a row that the
 * original predicate never sees. The two columns of a key may have different types, though, and a
 * text column converts itself to the type of most constants that are not text, so the copy holds
 * only for some pairs of key types and constants.
 */
public class JoinTransitiveFilterTest extends AbstractCairoTest {

    @Test
    public void testBindVariableCopiedAcrossTextKeyOnlyWhenText() throws Exception {
        assertMemoryLeak(() -> {
            createSymbolVarcharTables();
            final String expected = """
                    sym\tvk
                    42\t42
                    """;
            // A bind variable of a text type compares as text with every text type, so the copy holds.
            final String named = "SELECT l.sym, r.vk FROM l JOIN r ON l.sym = r.vk WHERE l.sym = :v";
            bindVariableService.clear();
            bindVariableService.setStr("v", "42");
            assertQuery(named).noLeakCheck().noRandomAccess()
                    .withPlanContaining("filter: :v::string=vk")
                    .withBatchPlanContaining("filter: l.sym = :v", "filter: r.vk = :v")
                    .returns(expected);
            bindVariableService.clear();
            bindVariableService.setVarchar("v", new Utf8String("42"));
            assertQuery(named).noLeakCheck().noRandomAccess()
                    .withPlanContaining("filter: vk=:v::varchar")
                    .withBatchPlanContaining("filter: l.sym = :v", "filter: r.vk = :v")
                    .returns(expected);

            // A CHAR compares as text too; no row holds 'x'.
            bindVariableService.clear();
            bindVariableService.setChar("v", 'x');
            assertQuery(named).noLeakCheck().noRandomAccess()
                    .withPlanContaining("filter: :v::char=vk")
                    .withBatchPlanContaining("filter: l.sym = :v", "filter: r.vk = :v")
                    .returns("sym\tvk\n");

            // An INT converts the VARCHAR, which fails on 's2', so the copy stays out.
            bindVariableService.clear();
            bindVariableService.setInt("v", 42);
            assertQuery(named).noLeakCheck().noRandomAccess()
                    .withPlanNotContaining("filter: vk", "=vk")
                    .withBatchPlanContaining("filter: l.sym = :v")
                    .withBatchPlanNotContaining("filter: r.vk")
                    .returns(expected);

            // An indexed bind variable without a type takes STRING from the comparison with a text column.
            final String indexed = "SELECT l.sym, r.vk FROM l JOIN r ON l.sym = r.vk WHERE l.sym = $1";
            bindVariableService.clear();
            assertQuery(indexed).noLeakCheck()
                    .withBatchPlanContaining("filter: l.sym = $1", "filter: r.vk = $1")
                    .assertsPlanContaining("filter: $0::string=vk");
            bindVariableService.clear();
            bindVariableService.setStr(0, "42");
            assertQuery(indexed).noLeakCheck().noRandomAccess()
                    .withPlanContaining("filter: $0::string=vk")
                    .withBatchPlanContaining("filter: l.sym = $1", "filter: r.vk = $1")
                    .returns(expected);
            bindVariableService.clear();
            bindVariableService.setLong(0, 42);
            assertQuery(indexed).noLeakCheck().noRandomAccess()
                    .withPlanNotContaining("filter: vk", "=vk")
                    .withBatchPlanContaining("filter: l.sym = $1")
                    .withBatchPlanNotContaining("filter: r.vk")
                    .returns(expected);
        });
    }

    @Test
    public void testBindVariableErrorsSurviveTextKeyCheck() throws Exception {
        // The optimiser looks a bind variable up before FunctionParser validates it, so a bad one must
        // still fail with the error of FunctionParser.
        assertMemoryLeak(() -> {
            createSymbolVarcharTables();
            bindVariableService.clear();
            assertExceptionNoLeakCheck(
                    "SELECT l.sym, r.vk FROM l JOIN r ON l.sym = r.vk WHERE l.sym = $0",
                    63,
                    "invalid bind variable index [value=0]"
            );
            assertExceptionNoLeakCheck(
                    "SELECT l.sym, r.vk FROM l JOIN r ON l.sym = r.vk WHERE l.sym = $99999999999",
                    63,
                    "invalid bind variable index [value=$99999999999]"
            );
            assertExceptionNoLeakCheck(
                    "SELECT l.sym, r.vk FROM l JOIN r ON l.sym = r.vk WHERE l.sym = :nope",
                    63,
                    "undefined bind variable: :nope"
            );
            try (SqlExecutionContextImpl context = new SqlExecutionContextImpl(engine, 1).with(AllowAllSecurityContext.INSTANCE, null)) {
                assertExceptionNoLeakCheck(
                        "SELECT l.sym, r.vk FROM l JOIN r ON l.sym = r.vk WHERE l.sym = $1",
                        0,
                        "bind variable service is not provided",
                        context
                );
            }
        });
    }

    @Test
    public void testCanonicalIntConstantCopiedBetweenSymbolKeys() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE l (sym SYMBOL)");
            execute("CREATE TABLE r (sym SYMBOL)");
            execute("CREATE TABLE r_idx (sym SYMBOL INDEX)");
            final String rows = """
                    INSERT INTO %s VALUES
                        ('0'), ('42'), ('-42'), ('1000'), ('042'), ('-0'), ('2147483647'), ('-2147483647'),
                        ('2147483648'), ('-2147483648'), ('x'), (null)
                    """;
            execute(String.format(rows, "l"));
            execute(String.format(rows, "r"));
            execute(String.format(rows, "r_idx"));

            // Integer constants copy between SYMBOL = SYMBOL keys on both indexed and unindexed tables;
            // the typed planner folds negative and constant-folded integer expressions into index scans too.
            for (String literal : new String[]{"0", "42", "-42", "2147483647", "-2147483647"}) {
                final String expected = "sym\tsym1\n" + literal + "\t" + literal + "\n";
                assertQuery("SELECT l.sym, r.sym FROM l JOIN r ON l.sym = r.sym WHERE l.sym = " + literal)
                        .noLeakCheck()
                        .noRandomAccess()
                        .withPlan("SelectedRecord\n" +
                                "    Hash Join Light\n" +
                                "      condition: r.sym=l.sym\n" +
                                "      symbolKeyJoin: true\n" +
                                "        Async JIT Filter workers: 1\n" +
                                "          filter: sym='" + literal + "'\n" +
                                "            PageFrame\n" +
                                "                Row forward scan\n" +
                                "                Frame forward scan on: l\n" +
                                "        Hash\n" +
                                "            Async JIT Filter workers: 1\n" +
                                "              filter: sym='" + literal + "'\n" +
                                "                PageFrame\n" +
                                "                    Row forward scan\n" +
                                "                    Frame forward scan on: r\n")
                        .withBatchPlan("-------------------------------------------\n" +
                                "| Id | Operation        | Table | Workers |\n" +
                                "-------------------------------------------\n" +
                                "|  0 | Projection       |       |       1 |\n" +
                                "|* 1 | └─Hash Join      |       |       1 |\n" +
                                "|* 2 |   ├─Table Scan   | l     |       1 |\n" +
                                "|  3 |   └─Hash Build   |       |       1 |\n" +
                                "|* 4 |     └─Table Scan | r     |       1 |\n" +
                                "-------------------------------------------\n" +
                                "\n" +
                                "  0 - columns: [l.sym, r.sym AS sym1]\n" +
                                "  1 - condition: l.sym = r.sym\n" +
                                "  2 - filter: l.sym = " + literal + "\n" +
                                "  4 - filter: r.sym = " + literal + "\n")
                        .returns(expected);
                assertQuery("SELECT l.sym, r_idx.sym FROM l JOIN r_idx ON l.sym = r_idx.sym WHERE l.sym = " + literal)
                        .noLeakCheck()
                        .noRandomAccess()
                        .withPlanContaining("Index forward scan on: sym deferred: true\n                  filter: sym='" + literal + "'")
                        .withBatchPlanContaining("Index Scan", "r_idx", "keys: sym = " + literal)
                        .returns(expected);
            }

            // Non-canonical, LONG, and folded integer expressions resolve to typed integer values before
            // symbol lookup, so they copy onto r_idx accurately without verbatim-token mismatch.
            final String[][] nonCanonical = {
                    {"1_000", "1000"},
                    {"042", "42"},
                    {"-0", "0"},
                    {"42L", "42"},
                    {"2147483648", "2147483648"},
                    {"-2147483648", "-2147483648"},
                    {"1 + 41", "42"},
                    {"43 - 1", "42"},
                    {"~(-43)", "42"},
                    {"~41", "-42"},
                    {"-(40 + 2)", "-42"}
            };
            for (String[] pair : nonCanonical) {
                final String literal = pair[0];
                final String value = pair[1];
                final String expected = "sym\tsym1\n" + value + "\t" + value + "\n";
                assertQuery("SELECT l.sym, r_idx.sym FROM l JOIN r_idx ON l.sym = r_idx.sym WHERE l.sym = " + literal)
                        .noLeakCheck()
                        .noRandomAccess()
                        .withPlanContaining("Index forward scan on: sym deferred: true\n                  filter: sym='" + value + "'")
                        .withBatchPlanContaining("Index Scan", "r_idx", "keys: sym = " + value)
                        .returns(expected);
            }
            assertExceptionNoLeakCheck(
                    "SELECT l.sym, r_idx.sym FROM l JOIN r_idx ON l.sym = r_idx.sym WHERE l.sym = 42.0",
                    75,
                    "there is no matching operator `=` with the argument types: SYMBOL = DOUBLE"
            );
        });
    }

    @Test
    public void testConstantCopiedAcrossKeyOfOneTypeOrTextLiteral() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE l (k INT, sym SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE r (k INT, vk VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO l VALUES
                        (1, 's2', '2024-01-01T00:00:00.000000Z'),
                        (2, '-42', '2024-01-01T01:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO r VALUES
                        (1, 's2', '2024-01-01T00:00:00.000000Z'),
                        (3, '-42', '2024-01-01T02:00:00.000000Z')
                    """);

            // Two columns of one type that is not text compare with any constant alike.
            assertQuery("SELECT l.k, r.k FROM l JOIN r ON l.k = r.k WHERE l.k = 1")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlan("""
                            SelectedRecord
                                Hash Join Light
                                  condition: r.k=l.k
                                    Async JIT Filter workers: 1
                                      filter: k=1
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: l
                                    Hash
                                        Async JIT Filter workers: 1
                                          filter: k=1
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: r
                            """)
                    .withBatchPlan("""
                            -------------------------------------------
                            | Id | Operation        | Table | Workers |
                            -------------------------------------------
                            |  0 | Projection       |       |       1 |
                            |* 1 | └─Hash Join      |       |       1 |
                            |* 2 |   ├─Table Scan   | l     |       1 |
                            |  3 |   └─Hash Build   |       |       1 |
                            |* 4 |     └─Table Scan | r     |       1 |
                            -------------------------------------------
                            
                              0 - columns: [l.k, r.k AS k1]
                              1 - condition: l.k = r.k
                              2 - filter: l.k = 1
                              4 - filter: r.k = 1
                            """)
                    .returns("""
                            k\tk1
                            1\t1
                            """);

            // Two timestamps of one precision read a number in the same unit.
            assertQuery("SELECT l.ts, r.ts FROM l JOIN r ON l.ts = r.ts WHERE l.ts = 1_704_067_200_000_000")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlan("""
                            SelectedRecord
                                Hash Join Light
                                  condition: r.ts=l.ts
                                    PageFrame
                                        Row forward scan
                                        Interval forward scan on: l
                                          intervals: [("2024-01-01T00:00:00.000000Z","2024-01-01T00:00:00.000000Z")]
                                    Hash
                                        PageFrame
                                            Row forward scan
                                            Interval forward scan on: r
                                              intervals: [("2024-01-01T00:00:00.000000Z","2024-01-01T00:00:00.000000Z")]
                            """)
                    .withBatchPlan("""
                            --------------------------------------------
                            | Id | Operation         | Table | Workers |
                            --------------------------------------------
                            |  0 | Projection        |       |       1 |
                            |* 1 | └─Hash Join       |       |       1 |
                            |* 2 |   ├─Interval Scan | l     |       1 |
                            |* 3 |   └─Interval Scan | r     |       1 |
                            --------------------------------------------
                            
                              0 - columns: [l.ts, r.ts AS ts1]
                              1 - condition: l.ts = r.ts
                              2 - intervals: ts in 2024-01-01T00:00:00Z
                              3 - intervals: ts in 2024-01-01T00:00:00Z
                            
                            Note
                              - operation 1 builds the input that reports fewer rows when it executes and probes the other
                            """)
                    .returns("""
                            ts\tts1
                            2024-01-01T00:00:00.000000Z\t2024-01-01T00:00:00.000000Z
                            """);

            // Every text type compares with a text literal, a STRING or a CHAR, as text.
            assertQuery("SELECT l.sym, r.vk FROM l JOIN r ON l.sym = r.vk WHERE l.sym = 's2'")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanContaining("filter: sym='s2'", "filter: vk='s2'")
                    .withBatchPlanContaining("filter: l.sym = 's2'", "filter: r.vk = 's2'")
                    .returns("""
                            sym\tvk
                            s2\ts2
                            """);
            assertQuery("SELECT l.sym, r.vk FROM l JOIN r ON l.sym = r.vk WHERE l.sym = 'x'")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanContaining("filter: sym='x'", "filter: vk='x'")
                    .withBatchPlanContaining("filter: l.sym = 'x'", "filter: r.vk = 'x'")
                    .returns("sym\tvk\n");

            // A regular expression matches the text of every text type the same way, including on
            // computed text columns and expression patterns.
            assertQuery("SELECT l.sym, r.vk FROM l JOIN r ON l.sym = r.vk WHERE l.sym ~ '4'")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanContaining("filter: sym ~ 4", "filter: vk ~ 4")
                    .withBatchPlanContaining("filter: l.sym ~ '4'", "filter: r.vk ~ '4'")
                    .returns("""
                            sym\tvk
                            -42\t-42
                            """);
            assertQuery("SELECT a.vk, b.vk FROM (SELECT concat(vk, '') vk FROM r) a JOIN (SELECT concat(vk, '') vk FROM r) b ON a.vk = b.vk WHERE a.vk ~ '4'")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlan("""
                            SelectedRecord
                                Hash Join Light
                                  condition: b.vk=a.vk
                                    Filter filter: vk ~ 4
                                        VirtualRecord
                                          functions: [concat([vk,''])]
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: r
                                    Hash
                                        Filter filter: vk ~ 4
                                            VirtualRecord
                                              functions: [concat([vk,''])]
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: r
                            """)
                    .withBatchPlan("""
                            ---------------------------------------------
                            | Id | Operation          | Table | Workers |
                            ---------------------------------------------
                            |  0 | Projection         |       |       1 |
                            |* 1 | └─Hash Join        |       |       1 |
                            |  2 |   ├─Projection     |       |       1 |
                            |* 3 |   │ └─Table Scan   | r     |       1 |
                            |  4 |   └─Hash Build     |       |       1 |
                            |  5 |     └─Projection   |       |       1 |
                            |* 6 |       └─Table Scan | r     |       1 |
                            ---------------------------------------------
                            
                              0 - columns: [a.vk, b.vk AS vk1]
                              1 - condition: a.vk = b.vk
                              2 - columns: [concat(vk, '') AS vk]
                              3 - filter: concat(vk, '') ~ '4'
                              5 - columns: [concat(vk, '') AS vk]
                              6 - filter: concat(vk, '') ~ '4'
                            """)
                    .returns("""
                            vk\tvk1
                            -42\t-42
                            """);
        });
    }

    @Test
    public void testConstantCopiedOnlyWhenKeyTypeIsKnown() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE l (k INT, vk VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE r (k INT, sym SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO l VALUES
                        (1, '-042', '2024-01-01T00:00:00.000000Z'),
                        (2, '7', '2024-01-01T01:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO r VALUES
                        (1, '-042', '2024-01-01T00:00:00.000000Z'),
                        (3, '-42', '2024-01-01T02:00:00.000000Z')
                    """);

            // The optimiser does not resolve the type of a computed column. A join key pairs two
            // columns of one type unless both are text or timestamps, so a column of another type on
            // the other side of the key tells it, wherever the predicate is.
            assertQuery("SELECT a.k, b.k FROM (SELECT k + 0 k FROM l) a JOIN r b ON a.k = b.k WHERE a.k = 1")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlan("""
                            SelectedRecord
                                Hash Join Light
                                  condition: b.k=a.k
                                    Filter filter: k=1
                                        VirtualRecord
                                          functions: [k+0]
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: l
                                    Hash
                                        Async JIT Filter workers: 1
                                          filter: k=1
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: r
                            """)
                    .withBatchPlan("""
                            -------------------------------------------
                            | Id | Operation        | Table | Workers |
                            -------------------------------------------
                            |  0 | Projection       |       |       1 |
                            |* 1 | └─Hash Join      |       |       1 |
                            |  2 |   ├─Projection   |       |       1 |
                            |* 3 |   │ └─Table Scan | l     |       1 |
                            |  4 |   └─Hash Build   |       |       1 |
                            |* 5 |     └─Table Scan | r     |       1 |
                            -------------------------------------------
                            
                              0 - columns: [a.k, b.k AS k1]
                              1 - condition: a.k = b.k
                              2 - columns: [k + 0 AS k]
                              3 - filter: k + 0 = 1
                              5 - filter: b.k = 1
                            """)
                    .returns("""
                            k\tk1
                            1\t1
                            """);
            assertQuery("SELECT a.k, b.k FROM l a JOIN (SELECT k + 0 k FROM r) b ON a.k = b.k WHERE a.k = 1")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlan("""
                            SelectedRecord
                                Hash Join Light
                                  condition: b.k=a.k
                                    Async JIT Filter workers: 1
                                      filter: k=1
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: l
                                    Hash
                                        Filter filter: k=1
                                            VirtualRecord
                                              functions: [k+0]
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: r
                            """)
                    .withBatchPlan("""
                            ---------------------------------------------
                            | Id | Operation          | Table | Workers |
                            ---------------------------------------------
                            |  0 | Projection         |       |       1 |
                            |* 1 | └─Hash Join        |       |       1 |
                            |* 2 |   ├─Table Scan     | l     |       1 |
                            |  3 |   └─Hash Build     |       |       1 |
                            |  4 |     └─Projection   |       |       1 |
                            |* 5 |       └─Table Scan | r     |       1 |
                            ---------------------------------------------
                            
                              0 - columns: [a.k, b.k AS k1]
                              1 - condition: a.k = b.k
                              2 - filter: a.k = 1
                              4 - columns: [k + 0 AS k]
                              5 - filter: k + 0 = 1
                            """)
                    .returns("""
                            k\tk1
                            1\t1
                            """);

            // Both computed columns are INT, with a bind variable in them or without, so the filter copies onto
            // both sides.
            assertQuery("SELECT a.k, b.k FROM (SELECT k + 0 k FROM l) a JOIN (SELECT k + 0 k FROM r) b ON a.k = b.k WHERE a.k = 1")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlan("""
                            SelectedRecord
                                Hash Join Light
                                  condition: b.k=a.k
                                    Filter filter: k=1
                                        VirtualRecord
                                          functions: [k+0]
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: l
                                    Hash
                                        Filter filter: k=1
                                            VirtualRecord
                                              functions: [k+0]
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: r
                            """)
                    .withBatchPlan("""
                            ---------------------------------------------
                            | Id | Operation          | Table | Workers |
                            ---------------------------------------------
                            |  0 | Projection         |       |       1 |
                            |* 1 | └─Hash Join        |       |       1 |
                            |  2 |   ├─Projection     |       |       1 |
                            |* 3 |   │ └─Table Scan   | l     |       1 |
                            |  4 |   └─Hash Build     |       |       1 |
                            |  5 |     └─Projection   |       |       1 |
                            |* 6 |       └─Table Scan | r     |       1 |
                            ---------------------------------------------
                            
                              0 - columns: [a.k, b.k AS k1]
                              1 - condition: a.k = b.k
                              2 - columns: [k + 0 AS k]
                              3 - filter: k + 0 = 1
                              5 - columns: [k + 0 AS k]
                              6 - filter: k + 0 = 1
                            """)
                    .returns("""
                            k\tk1
                            1\t1
                            """);
            bindVariableService.clear();
            bindVariableService.setInt(0, 0);
            assertQuery("SELECT a.k, b.k FROM (SELECT k + $1 k FROM l) a JOIN (SELECT k + $1 k FROM r) b ON a.k = b.k WHERE a.k = 1")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlan("""
                            SelectedRecord
                                Hash Join Light
                                  condition: b.k=a.k
                                    Filter filter: k=1
                                        VirtualRecord
                                          functions: [k+$0::int]
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: l
                                    Hash
                                        Filter filter: k=1
                                            VirtualRecord
                                              functions: [k+$0::int]
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: r
                            """)
                    .withBatchPlan("""
                            ---------------------------------------------
                            | Id | Operation          | Table | Workers |
                            ---------------------------------------------
                            |  0 | Projection         |       |       1 |
                            |* 1 | └─Hash Join        |       |       1 |
                            |  2 |   ├─Projection     |       |       1 |
                            |* 3 |   │ └─Table Scan   | l     |       1 |
                            |  4 |   └─Hash Build     |       |       1 |
                            |  5 |     └─Projection   |       |       1 |
                            |* 6 |       └─Table Scan | r     |       1 |
                            ---------------------------------------------
                            
                              0 - columns: [a.k, b.k AS k1]
                              1 - condition: a.k = b.k
                              2 - columns: [k + $1 AS k]
                              3 - filter: k + $1 = 1
                              5 - columns: [k + $1 AS k]
                              6 - filter: k + $1 = 1
                            """)
                    .returns("""
                            k\tk1
                            1\t1
                            """);
            bindVariableService.clear();

            // A text column pairs with a computed text column of any text type: only a text literal
            // copies. The STRING that concat() returns converts itself to INT, and '-042' matches -42,
            // while the SYMBOL would compare as the text '-42'.
            assertQuery("SELECT a.vk, b.sym FROM (SELECT concat(vk, '') vk FROM l) a JOIN r b ON a.vk = b.sym WHERE a.vk = -42")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanNotContaining("filter: sym", "=sym")
                    .withBatchPlanContaining("filter: concat(vk, '') = -42")
                    .withBatchPlanNotContaining("filter: b.sym")
                    .returns("""
                            vk\tsym
                            -042\t-042
                            """);
            assertQuery("SELECT a.vk, b.sym FROM (SELECT concat(vk, '') vk FROM l) a JOIN r b ON a.vk = b.sym WHERE a.vk = '7'")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanContaining("filter: sym='7'")
                    .withBatchPlanContaining("filter: concat(vk, '') = '7'", "filter: b.sym = '7'")
                    .returns("vk\tsym\n");

            // Base text column paired with a computed text column: numeric constant must not copy onto
            // the computed side, which would fail to cast non-numeric rows such as 'x'.
            execute("CREATE TABLE l_txt (vk VARCHAR)");
            execute("INSERT INTO l_txt VALUES ('-42'), ('x')");
            assertQuery("SELECT a.sym, b.vk FROM r a JOIN (SELECT concat(vk, '') vk FROM l_txt) b ON a.sym = b.vk WHERE a.sym = -42")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanNotContaining("filter: vk")
                    .withBatchPlanContaining("filter: a.sym = -42")
                    .withBatchPlanNotContaining("filter: concat(vk")
                    .returns("""
                            sym\tvk
                            -42\t-42
                            """);

            // dateadd() keeps the precision of ts, so the filter copies onto r, and the interval scan passes the
            // zero-offset projection.
            assertQuery("SELECT a.ts, b.ts FROM l a JOIN (SELECT dateadd('h', 0, ts) ts FROM r) b ON a.ts = b.ts WHERE a.ts = '2024-01-01'")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlan("""
                            SelectedRecord
                                Hash Join Light
                                  condition: ts=a.ts
                                    PageFrame
                                        Row forward scan
                                        Interval forward scan on: l
                                          intervals: [("2024-01-01T00:00:00.000000Z","2024-01-01T00:00:00.000000Z")]
                                    Hash
                                        VirtualRecord
                                          functions: [dateadd('h',0,ts)]
                                            PageFrame
                                                Row forward scan
                                                Interval forward scan on: r
                                                  intervals: [("2024-01-01T00:00:00.000000Z","2024-01-01T00:00:00.000000Z")]
                            """)
                    .withBatchPlan("""
                            ----------------------------------------------
                            | Id | Operation           | Table | Workers |
                            ----------------------------------------------
                            |  0 | Projection          |       |       1 |
                            |* 1 | └─Hash Join         |       |       1 |
                            |* 2 |   ├─Interval Scan   | l     |       1 |
                            |  3 |   └─Projection      |       |       1 |
                            |* 4 |     └─Interval Scan | r     |       1 |
                            ----------------------------------------------
                            
                              0 - columns: [a.ts, b.ts AS ts1]
                              1 - condition: a.ts = b.ts
                              2 - intervals: ts in 2024-01-01T00:00:00Z
                              3 - columns: [dateadd('h', 0, ts) AS ts]
                              4 - intervals: ts in 2024-01-01T00:00:00Z
                            
                            Note
                              - operation 1 builds the input that reports fewer rows when it executes and probes the other
                            """)
                    .returns("""
                            ts\tts1
                            2024-01-01T00:00:00.000000Z\t2024-01-01T00:00:00.000000Z
                            """);
            assertQuery("SELECT a.ts, b.ts FROM (SELECT dateadd('h', 0, ts) ts FROM l) a JOIN r b ON a.ts = b.ts WHERE a.ts = '2024-01-01'")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanContaining("Interval forward scan on: r")
                    .withBatchPlanContaining("Interval Scan   | r", "intervals: ts in 2024-01-01T00:00:00Z")
                    .returns("""
                            ts\tts1
                            2024-01-01T00:00:00.000000Z\t2024-01-01T00:00:00.000000Z
                            """);
            bindVariableService.clear();
            bindVariableService.setInt(0, 0);
            assertQuery("SELECT a.ts, b.ts FROM (SELECT dateadd('h', $1, ts) ts FROM l) a JOIN r b ON a.ts = b.ts WHERE a.ts = '2024-01-01'")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanContaining("Interval forward scan on: r")
                    .withBatchPlanContaining("Interval Scan | r", "intervals: ts in 2024-01-01T00:00:00Z")
                    .returns("""
                            ts\tts1
                            2024-01-01T00:00:00.000000Z\t2024-01-01T00:00:00.000000Z
                            """);
            bindVariableService.clear();

            // TIMESTAMP_NS paired with a computed TIMESTAMP column must not copy numeric constants.
            execute("CREATE TABLE l_us (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE r_ns (ts TIMESTAMP_NS) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO l_us VALUES (1_000), (2_000)");
            execute("INSERT INTO r_ns VALUES (1_000), (1_000_000)");
            assertQuery("SELECT r_ns.ts, b.ts FROM r_ns JOIN (SELECT dateadd('h', 0, ts) ts FROM l_us) b ON r_ns.ts = b.ts WHERE r_ns.ts = 1_000_000")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanNotContaining("filter: ts", "Interval forward scan on: l_us")
                    .withBatchPlanContaining("Table Scan    | l_us", "Interval Scan | r_ns")
                    .withBatchPlanNotContaining("Interval Scan | l_us", "filter:")
                    .returns("""
                            ts\tts1
                            1970-01-01T00:00:00.001000000Z\t1970-01-01T00:00:00.001000Z
                            """);
        });
    }

    @Test
    public void testFusedGroupByMatchesOrdinaryOverSymbolVarcharKey() throws Exception {
        // QueryFuzzTest found the fused hash join GROUP BY returning a row where the ordinary plan
        // failed: both carried the copy r.vk = -42 of l.sym = -42, and only the fused plan skipped it,
        // because its build (l) was empty. With l holding the key, the fused plan failed too.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE l (sym SYMBOL, lk LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE r (vk VARCHAR, k INT, c1 DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO l VALUES
                        ('s1', 1, '2024-01-01T00:00:00.000000Z'),
                        ('s2', 102, '2024-01-01T01:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO r VALUES
                        ('s2', 1, 1.5, '2024-01-01T00:00:00.000000Z'),
                        ('-42', 2, 2.5, '2024-01-01T01:00:00.000000Z'),
                        ('-42', null, 3.5, '2024-01-01T02:00:00.000000Z')
                    """);
            final String query = """
                    SELECT count(*) AS a0, min(r.c1) AS a1, count() AS a2, count(r.k) AS a3
                    FROM l JOIN r ON l.sym = r.vk
                    WHERE l.lk != cast(102::BYTE AS INT) AND l.sym = -42 AND r.ts IS NOT NULL""";
            assertFusedAndOrdinary(query, """
                    a0\ta1\ta2\ta3
                    0\tnull\t0\t0
                    """);
            execute("INSERT INTO l VALUES ('-42', 5, '2024-01-01T02:00:00.000000Z'), ('-42', 102, '2024-01-01T03:00:00.000000Z')");
            assertFusedAndOrdinary(query, """
                    a0\ta1\ta2\ta3
                    2\t2.5\t2\t1
                    """);
        });
    }

    @Test
    public void testIntConstantNotCopiedBetweenTextKeys() throws Exception {
        // A STRING or VARCHAR converts itself to the INT it compares with. The copy of l.x = -42 would
        // fail on r.x = 'x', which no l row matches.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE l (vk VARCHAR, s STRING)");
            execute("CREATE TABLE r (vk VARCHAR, s STRING)");
            execute("INSERT INTO l VALUES ('-42', '-42'), ('7', '7')");
            execute("INSERT INTO r VALUES ('-42', '-42'), ('x', 'x')");
            for (String lc : new String[]{"vk", "s"}) {
                for (String rc : new String[]{"vk", "s"}) {
                    assertQuery("SELECT l." + lc + " a, r." + rc + " b FROM l JOIN r ON l." + lc + " = r." + rc + " WHERE l." + lc + " = -42")
                            .noLeakCheck()
                            .noRandomAccess()
                            .withPlan("SelectedRecord\n" +
                                    "    Hash Join Light\n" +
                                    "      condition: r." + rc + "=l." + lc + "\n" +
                                    "        PageFrame\n" +
                                    "            Row forward scan\n" +
                                    "            Frame forward scan on: r\n" +
                                    "        Hash\n" +
                                    "            Async Filter workers: 1\n" +
                                    "              filter: " + lc + "=-42\n" +
                                    "                PageFrame\n" +
                                    "                    Row forward scan\n" +
                                    "                    Frame forward scan on: l\n")
                            .withBatchPlan("-------------------------------------------\n" +
                                    "| Id | Operation        | Table | Workers |\n" +
                                    "-------------------------------------------\n" +
                                    "|  0 | Projection       |       |       1 |\n" +
                                    "|* 1 | └─Hash Join      |       |       1 |\n" +
                                    "|  2 |   ├─Table Scan   | r     |       1 |\n" +
                                    "|  3 |   └─Hash Build   |       |       1 |\n" +
                                    "|* 4 |     └─Table Scan | l     |       1 |\n" +
                                    "-------------------------------------------\n" +
                                    "\n" +
                                    "  0 - columns: [l." + lc + " AS a, r." + rc + " AS b]\n" +
                                    "  1 - condition: l." + lc + " = r." + rc + "\n" +
                                    "  4 - filter: l." + lc + " = -42\n")
                            .returns("""
                                    a\tb
                                    -42\t-42
                                    """);
                }
            }
        });
    }

    @Test
    public void testIntConstantNotCopiedFromSymbolKeyToTextKey() throws Exception {
        // A SYMBOL compares with the INT -42 as the text '-42', while a VARCHAR or a STRING converts
        // itself to INT. The copy r.x = -42 of l.sym = -42 failed on r.x = 's2'.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE l (sym SYMBOL, lk LONG)");
            execute("CREATE TABLE r (vk VARCHAR, s STRING, c1 DOUBLE)");
            execute("INSERT INTO l VALUES ('-42', 1), ('s2', 2)");
            execute("INSERT INTO r VALUES ('-42', '-42', 1.5), ('s2', 's2', 2.5), ('-042', '-042', 3.5)");
            for (String rc : new String[]{"vk", "s"}) {
                assertQuery("SELECT l.sym, r." + rc + " x, r.c1 FROM l JOIN r ON l.sym = r." + rc + " WHERE l.sym = -42")
                        .noLeakCheck()
                        .noRandomAccess()
                        .withPlan("SelectedRecord\n" +
                                "    Hash Join Light\n" +
                                "      condition: r." + rc + "=l.sym\n" +
                                "        PageFrame\n" +
                                "            Row forward scan\n" +
                                "            Frame forward scan on: r\n" +
                                "        Hash\n" +
                                "            Async JIT Filter workers: 1\n" +
                                "              filter: sym='-42'\n" +
                                "                PageFrame\n" +
                                "                    Row forward scan\n" +
                                "                    Frame forward scan on: l\n")
                        .withBatchPlan("-------------------------------------------\n" +
                                "| Id | Operation        | Table | Workers |\n" +
                                "-------------------------------------------\n" +
                                "|  0 | Projection       |       |       1 |\n" +
                                "|* 1 | └─Hash Join      |       |       1 |\n" +
                                "|  2 |   ├─Table Scan   | r     |       1 |\n" +
                                "|  3 |   └─Hash Build   |       |       1 |\n" +
                                "|* 4 |     └─Table Scan | l     |       1 |\n" +
                                "-------------------------------------------\n" +
                                "\n" +
                                "  0 - columns: [l.sym, r." + rc + " AS x, r.c1]\n" +
                                "  1 - condition: l.sym = r." + rc + "\n" +
                                "  4 - filter: l.sym = -42\n")
                        .returns("""
                                sym\tx\tc1
                                -42\t-42\t1.5
                                """);
                assertQuery("SELECT l.sym, r." + rc + " x, r.c1 FROM r JOIN l ON l.sym = r." + rc + " WHERE l.sym = -42")
                        .noLeakCheck()
                        .noRandomAccess()
                        .returns("""
                                sym\tx\tc1
                                -42\t-42\t1.5
                                """);
            }
        });
    }

    @Test
    public void testIntConstantNotCopiedFromSymbolKeyToTextKeyInEveryJoin() throws Exception {
        assertMemoryLeak(() -> {
            createSymbolVarcharTables();
            final String expected = """
                    sym\tvk
                    42\t42
                    """;
            for (String joinType : new String[]{"JOIN", "LEFT JOIN", "RIGHT JOIN", "FULL JOIN"}) {
                assertQuery("SELECT l.sym, r.vk FROM l " + joinType + " r ON l.sym = r.vk WHERE l.sym = 42")
                        .noLeakCheck()
                        .inferRandomAccess()
                        .withPlanNotContaining("filter: vk", "=vk")
                        .withBatchPlanContaining("filter: l.sym = 42")
                        .withBatchPlanNotContaining("filter: r.vk")
                        .returns(expected);
            }
            // The r rows precede the l rows, so ASOF and LT JOIN find the r row of the key.
            for (String joinType : new String[]{"ASOF JOIN", "LT JOIN"}) {
                assertQuery("SELECT l.sym, r.vk FROM l " + joinType + " r ON l.sym = r.vk WHERE l.sym = 42")
                        .noLeakCheck()
                        .inferRandomAccess()
                        .withPlanNotContaining("filter: vk", "=vk")
                        .withBatchPlanContaining("filter: l.sym = 42")
                        .withBatchPlanNotContaining("filter: r.vk")
                        .returns(expected);
            }
            // The predicate on the projection of a join reaches the join through the sub-query.
            assertQuery("SELECT * FROM (SELECT l.sym AS k, r.vk FROM l JOIN r ON l.sym = r.vk) WHERE k = 42")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanNotContaining("filter: vk", "=vk")
                    .withBatchPlanContaining("filter: l.sym = 42")
                    .withBatchPlanNotContaining("filter: r.vk")
                    .returns("""
                            k\tvk
                            42\t42
                            """);
        });
    }

    @Test
    public void testIntConstantNotCopiedFromTextKeyToSymbolKey() throws Exception {
        // A VARCHAR or a STRING converts itself to INT, so l.x = '-042' matches -42, while the copy
        // r.sym = -42 compares the SYMBOL with the text '-42' and dropped the r row that joins.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE l (vk VARCHAR, s STRING)");
            execute("CREATE TABLE r (sym SYMBOL)");
            execute("INSERT INTO l VALUES ('-042', '-042'), ('7', '7')");
            execute("INSERT INTO r VALUES ('-042'), ('-42'), ('x')");
            for (String lc : new String[]{"vk", "s"}) {
                assertQuery("SELECT l." + lc + " x, r.sym FROM l JOIN r ON l." + lc + " = r.sym WHERE l." + lc + " = -42")
                        .noLeakCheck()
                        .noRandomAccess()
                        .withPlanNotContaining("filter: sym", "=sym")
                        .withBatchPlanContaining("filter: l." + lc + " = -42")
                        .withBatchPlanNotContaining("filter: r.sym")
                        .returns("""
                                x\tsym
                                -042\t-042
                                """);
            }
        });
    }

    @Test
    public void testJoinSubqueryCollidingAndAutoAliasedRightJoin() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE x (id INT, flag BYTE)");
            execute("CREATE TABLE y (id INT, v INT)");
            execute("CREATE TABLE b (k BYTE)");
            execute("INSERT INTO x VALUES (1, 0)");
            execute("INSERT INTO y VALUES (1, 10)");
            execute("INSERT INTO b VALUES (0), (1)");

            final String expectedRight = """
                    k\tk1
                    0\t0
                    0\t1
                    """;
            // Explicit colliding alias: y.v AS flag, x.flag AS k must resolve sub.k as BYTE (zero-default),
            // so RIGHT JOIN and FULL JOIN do not push k=0 onto b and drop the unmatched row.
            assertQuery("""
                    SELECT sub.k, b.k
                    FROM (SELECT y.v AS flag, x.flag AS k FROM x JOIN y ON x.id = y.id) sub
                    RIGHT JOIN b ON sub.k = b.k
                    WHERE sub.k = 0""")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanNotContaining("filter: k=0", "filter: 0=k")
                    .withBatchPlanContaining("Hash Right Join", "filter: sub.k = 0")
                    .withBatchPlanNotContaining("filter: b.k")
                    .returns(expectedRight);

            assertQuery("""
                    SELECT sub.k, b.k
                    FROM (SELECT y.v AS flag, x.flag AS k FROM x JOIN y ON x.id = y.id) sub
                    FULL JOIN b ON sub.k = b.k
                    WHERE sub.k = 0""")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanNotContaining("filter: k=0", "filter: 0=k")
                    .withBatchPlanContaining("Hash Full Join", "filter: sub.k = 0")
                    .withBatchPlanNotContaining("filter: b.k")
                    .returns(expectedRight);

            // Positive control: sub.flag is INT (rejects NULL), so WHERE sub.flag = 10 pushes onto b_int.
            execute("CREATE TABLE b_int (k INT)");
            execute("INSERT INTO b_int VALUES (0), (10)");
            assertQuery("""
                    SELECT sub.flag, b_int.k
                    FROM (SELECT y.v AS flag, x.flag AS k FROM x JOIN y ON x.id = y.id) sub
                    RIGHT JOIN b_int ON sub.flag = b_int.k
                    WHERE sub.flag = 10""")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanContaining("filter: k=10")
                    .withBatchPlanContaining("filter: y.v = 10", "filter: b_int.k = 10")
                    .withBatchPlanNotContaining("Hash Right Join")
                    .returns("""
                            flag\tk
                            10\t10
                            """);

            // Unqualified multi-join lookup (dot == -1): sub.k resolves x.flag (BYTE) and does not push,
            // while sub.flag resolves y.v (INT) and pushes onto b_int.
            assertQuery("""
                    SELECT sub.k, b.k
                    FROM (SELECT v AS flag, flag AS k FROM x JOIN y ON x.id = y.id) sub
                    RIGHT JOIN b ON sub.k = b.k
                    WHERE sub.k = 0""")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanNotContaining("filter: k=0", "filter: 0=k")
                    .withBatchPlanContaining("Hash Right Join", "filter: sub.k = 0")
                    .withBatchPlanNotContaining("filter: b.k")
                    .returns(expectedRight);

            assertQuery("""
                    SELECT sub.flag, b_int.k
                    FROM (SELECT v AS flag, flag AS k FROM x JOIN y ON x.id = y.id) sub
                    RIGHT JOIN b_int ON sub.flag = b_int.k
                    WHERE sub.flag = 10""")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanContaining("filter: k=10")
                    .withBatchPlanContaining("filter: y.v = 10", "filter: b_int.k = 10")
                    .withBatchPlanNotContaining("Hash Right Join")
                    .returns("""
                            flag\tk
                            10\t10
                            """);

            // Auto-aliased flag1: y2.flag claims "flag" (INT), x2.flag gets "flag1" (BYTE).
            execute("CREATE TABLE x2 (id INT, flag BYTE)");
            execute("CREATE TABLE y2 (id INT, flag INT)");
            execute("INSERT INTO x2 VALUES (1, 0)");
            execute("INSERT INTO y2 VALUES (1, 10)");

            assertQuery("""
                    SELECT sub.flag1, b.k
                    FROM (SELECT y2.flag, x2.flag FROM x2 JOIN y2 ON x2.id = y2.id) sub
                    RIGHT JOIN b ON sub.flag1 = b.k
                    WHERE sub.flag1 = 0""")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanNotContaining("filter: k=0", "filter: 0=k")
                    .withBatchPlanContaining("Hash Right Join", "filter: sub.flag1 = 0")
                    .withBatchPlanNotContaining("filter: b.k")
                    .returns("""
                            flag1\tk
                            0\t0
                            0\t1
                            """);
        });
    }

    @Test
    public void testJoinSubqueryNonFirstTableColumnTypeResolved() throws Exception {
        assertMemoryLeak(() -> {
            // x deliberately omits k and ts so resolving a.ts and a.k must inspect non-first table y.
            execute("CREATE TABLE x (id INT, x_ts TIMESTAMP) TIMESTAMP(x_ts) PARTITION BY DAY");
            execute("CREATE TABLE y (id INT, k INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE r (k INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO x VALUES
                        (1, '2024-02-20T00:00:00.000000Z'),
                        (2, '2024-02-21T00:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO y VALUES
                        (1, 1, '2024-02-20T00:00:00.000000Z'),
                        (2, 2, '2024-02-21T00:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO r VALUES
                        (1, '2024-02-20T00:00:00.000000Z'),
                        (2, '2024-02-21T00:00:00.000000Z')
                    """);

            final String tsExpected = """
                    ts\tts1
                    2024-02-20T00:00:00.000000Z\t2024-02-20T00:00:00.000000Z
                    """;
            // Non-first table's timestamp column in a join subquery preserves interval pruning on r.
            assertQuery("""
                    SELECT a.ts, r.ts
                    FROM (SELECT y.ts FROM x JOIN y ON x.id = y.id) a
                    JOIN r ON a.ts = r.ts
                    WHERE a.ts = '2024-02-20'""")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanContaining("Interval forward scan on: r")
                    .withBatchPlanContaining("Interval Scan     | r", "Interval Scan | y")
                    .returns(tsExpected);

            // Reverse order preserves interval pruning into y inside the join subquery.
            assertQuery("""
                    SELECT a.ts, r.ts
                    FROM r
                    JOIN (SELECT y.ts FROM x JOIN y ON x.id = y.id) a ON r.ts = a.ts
                    WHERE r.ts = '2024-02-20'""")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .timestamp("ts1")
                    .withPlanContaining("Interval forward scan on: y")
                    .withBatchPlanContaining("Interval Scan | y", "Interval Scan         | r")
                    .returns(tsExpected);

            // Two join subqueries on INT = INT push the filter into both inner tables.
            assertQuery("""
                    SELECT a.k, b.k
                    FROM (SELECT y.k FROM x JOIN y ON x.id = y.id) a
                    JOIN (SELECT y.k FROM x JOIN y ON x.id = y.id) b ON a.k = b.k
                    WHERE a.k = 1""")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .withPlan("""
                            SelectedRecord
                                Hash Join
                                  condition: k=a.k
                                    SelectedRecord
                                        Hash Join Light
                                          condition: y.id=x.id
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: x
                                            Hash
                                                Async JIT Filter workers: 1
                                                  filter: k=1
                                                    PageFrame
                                                        Row forward scan
                                                        Frame forward scan on: y
                                    Hash
                                        SelectedRecord
                                            Hash Join Light
                                              condition: y.id=x.id
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: x
                                                Hash
                                                    Async JIT Filter workers: 1
                                                      filter: k=1
                                                        PageFrame
                                                            Row forward scan
                                                            Frame forward scan on: y
                            """)
                    .withBatchPlan("""
                            ------------------------------------------------------
                            |  Id | Operation                  | Table | Workers |
                            ------------------------------------------------------
                            |   0 | Projection                 |       |       1 |
                            |*  1 | └─Hash Join                |       |       1 |
                            |   2 |   ├─Projection             |       |       1 |
                            |*  3 |   │ └─Hash Join            |       |       1 |
                            |   4 |   │   ├─Table Scan         | x     |       1 |
                            |   5 |   │   └─Hash Build         |       |       1 |
                            |   6 |   │     └─Shared Result #1 |       |       1 |
                            |*  7 |   │       └─Table Scan     | y     |       1 |
                            |   8 |   └─Hash Build             |       |       1 |
                            |   9 |     └─Projection           |       |       1 |
                            |* 10 |       └─Hash Join          |       |       1 |
                            |  11 |         ├─Table Scan       | x     |       1 |
                            |  12 |         └─Hash Build       |       |       1 |
                            |  13 |           └─Shared Read #1 |       |       1 |
                            ------------------------------------------------------
                            
                               0 - columns: [a.k, b.k AS k1]
                               1 - condition: a.k = b.k
                               2 - columns: [y.k]
                               3 - condition: x.id = y.id
                               6 - rows: handed out to 2 readers
                               7 - filter: y.k = 1
                               9 - columns: [y.k]
                              10 - condition: x.id = y.id
                            """)
                    .returns("""
                            k\tk1
                            1\t1
                            """);

            // Shadowed column: inner join first table x has TIMESTAMP while projected y_ns.ts is TIMESTAMP_NS.
            // Resolving y_ns.ts via getSourceColumnType keeps the numeric filter on r (TIMESTAMP) from
            // copying onto y_ns (TIMESTAMP_NS) and dropping the matching row.
            execute("CREATE TABLE x_us (id INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE y_ns (id INT, ts TIMESTAMP_NS) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE r_us (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO x_us VALUES (1, 9_999)");
            execute("INSERT INTO y_ns VALUES (1, 1_000_000)");
            execute("INSERT INTO r_us VALUES (1_000)");
            assertQuery("""
                    SELECT r_us.ts, a.ts
                    FROM r_us
                    JOIN (SELECT y_ns.ts ts FROM x_us JOIN y_ns ON x_us.id = y_ns.id) a ON r_us.ts = a.ts
                    WHERE r_us.ts = 1_000""")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .timestamp("ts")
                    .withPlanNotContaining("Interval forward scan on: y_ns")
                    .withBatchPlanContaining("Table Scan | y_ns", "Interval Scan      | r_us")
                    .withBatchPlanNotContaining("Interval Scan | y_ns", "filter:")
                    .returns("""
                            ts\tts1
                            1970-01-01T00:00:00.001000Z\t1970-01-01T00:00:00.001000000Z
                            """);
        });
    }

    @Test
    public void testMalformedCastTargetNotCopiedAcrossTextKey() throws Exception {
        assertMemoryLeak(() -> {
            createSymbolVarcharTables();
            execute("CREATE TABLE r_sym (sym SYMBOL INDEX)");
            execute("INSERT INTO r_sym VALUES ('42'), ('s2'), ('042'), ('x')");
            execute("CREATE TABLE l_str (s STRING)");
            execute("INSERT INTO l_str VALUES ('42'), ('7')");
            execute("CREATE TABLE l_num (sym SYMBOL)");
            execute("INSERT INTO l_num VALUES ('42'), ('042'), ('s1')");
            execute("CREATE TABLE r_num (vk VARCHAR)");
            execute("INSERT INTO r_num VALUES ('42'), ('042')");

            final String expected = """
                    sym\tvk
                    42\t42
                    """;

            // Non-text cast targets (resolved as INT) must not copy onto r.vk (which holds 's2').
            for (String expr : new String[]{
                    "cast('42' as (1 + 1))",
                    "cast('42' as (-1))"
            }) {
                assertQuery("SELECT l.sym, r.vk FROM l JOIN r ON l.sym = r.vk WHERE l.sym = " + expr)
                        .noLeakCheck()
                        .noRandomAccess()
                        .withPlanNotContaining("filter: vk", "=vk")
                        .withBatchPlanContaining("filter: l.sym = 42")
                        .withBatchPlanNotContaining("filter: r.vk")
                        .returns(expected);
            }
            // Text-typed cast targets safely copy as text without failing on non-numeric rows.
            for (String expr : new String[]{
                    "cast('42' as cast('a' as varchar))",
                    "cast('42' as ('42'))"
            }) {
                assertQuery("SELECT l.sym, r.vk FROM l JOIN r ON l.sym = r.vk WHERE l.sym = " + expr)
                        .noLeakCheck()
                        .noRandomAccess()
                        .withPlanContaining("filter: vk='42'")
                        .withBatchPlanContaining("filter: l.sym = '42'", "filter: r.vk = '42'")
                        .returns(expected);
            }
            assertExceptionNoLeakCheck(
                    "SELECT l.sym, r.vk FROM l JOIN r ON l.sym = r.vk WHERE l.sym = '42'::(1 + 1)",
                    69,
                    "type definition is expected"
            );

            // Reversed predicate operand order.
            assertQuery("SELECT l.sym, r.vk FROM l JOIN r ON l.sym = r.vk WHERE cast('42' as (1 + 1)) = l.sym")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanNotContaining("filter: vk", "=vk")
                    .withBatchPlanContaining("filter: 42 = l.sym")
                    .withBatchPlanNotContaining("filter: r.vk")
                    .returns(expected);

            // SYMBOL = SYMBOL join folds cast('42' as (1 + 1)) to INT(42) and pushes onto r_sym's index.
            assertQuery("SELECT l.sym, r_sym.sym FROM l JOIN r_sym ON l.sym = r_sym.sym WHERE l.sym = cast('42' as (1 + 1))")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanContaining("Index forward scan on: sym deferred: true\n                  filter: sym='42'")
                    .withBatchPlanContaining("Index Scan", "r_sym", "keys: sym = 42")
                    .returns("""
                            sym\tsym1
                            42\t42
                            """);

            // STRING = VARCHAR join with non-numeric row 's2' in r.vk.
            assertQuery("SELECT l_str.s, r.vk FROM l_str JOIN r ON l_str.s = r.vk WHERE l_str.s = cast('42' as (1 + 1))")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanNotContaining("filter: vk", "=vk")
                    .withBatchPlanContaining("filter: l_str.s = 42")
                    .withBatchPlanNotContaining("filter: r.vk")
                    .returns("""
                            s\tvk
                            42\t42
                            """);

            // Filter on slave VARCHAR column: r_num.vk = 42 matches '042' via INT cast, so
            // it must not copy onto l_num.sym (which compares as text '42' and would drop '042').
            assertQuery("SELECT l_num.sym, r_num.vk FROM l_num JOIN r_num ON l_num.sym = r_num.vk WHERE r_num.vk = cast('42' as (1 + 1)) ORDER BY l_num.sym")
                    .noLeakCheck()
                    .withPlanNotContaining("filter: sym", "=sym")
                    .withBatchPlanContaining("filter: r_num.vk = 42")
                    .withBatchPlanNotContaining("filter: l_num.sym")
                    .returns("""
                            sym\tvk
                            042\t042
                            42\t42
                            """);

            // Positive controls: valid text casts have rhs.type == CONSTANT and still copy across the join.
            assertQuery("SELECT l.sym, r.vk FROM l JOIN r ON l.sym = r.vk WHERE l.sym = cast('42' as STRING)")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanContaining("filter: vk='42'")
                    .withBatchPlanContaining("filter: l.sym = '42'", "filter: r.vk = '42'")
                    .returns(expected);
            assertQuery("SELECT l.sym, r.vk FROM l JOIN r ON l.sym = r.vk WHERE l.sym = '42'::VARCHAR")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanContaining("filter: vk='42'")
                    .withBatchPlanContaining("filter: l.sym = '42'", "filter: r.vk = '42'")
                    .returns(expected);
            assertQuery("SELECT l.sym, r.vk FROM l JOIN r ON l.sym = r.vk WHERE l.sym = 'x'::CHAR")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanContaining("filter: vk='x'")
                    .withBatchPlanContaining("filter: l.sym = 'x'", "filter: r.vk = 'x'")
                    .returns("sym\tvk\n");
        });
    }

    @Test
    public void testMalformedCastTargetReportsFunctionParserErrors() throws Exception {
        assertMemoryLeak(() -> {
            createSymbolVarcharTables();
            execute("CREATE TABLE r_sym (sym SYMBOL INDEX)");
            execute("INSERT INTO r_sym VALUES ('42'), ('s2'), ('042')");
            execute("CREATE TABLE l_str (s STRING)");
            execute("INSERT INTO l_str VALUES ('42'), ('s1')");

            // FUNCTION targets in CAST(... AS <rhs>) must reach FunctionParser instead of tripping
            // AssertionError in SqlOptimiser.isTextConstant().
            assertExceptionNoLeakCheck(
                    "SELECT l.sym, r.vk FROM l JOIN r ON l.sym = r.vk WHERE l.sym = cast('42' as now())",
                    63,
                    "there is no matching function `cast` with the argument types: (STRING, TIMESTAMP)"
            );
            assertExceptionNoLeakCheck(
                    "SELECT l.sym, r.vk FROM l JOIN r ON l.sym = r.vk WHERE l.sym = CAST('42' AS NOW())",
                    63,
                    "there is no matching function `cast` with the argument types: (STRING, TIMESTAMP)"
            );
            assertExceptionNoLeakCheck(
                    "SELECT l.sym, r.vk FROM l JOIN r ON l.sym = r.vk WHERE l.sym = cast('42' as current_user())",
                    63,
                    "there is no matching function `cast` with the argument types: (STRING, STRING)"
            );

            // Reversed operand order, filter on slave, SYMBOL = SYMBOL, and STRING = VARCHAR joins.
            assertExceptionNoLeakCheck(
                    "SELECT l.sym, r.vk FROM l JOIN r ON l.sym = r.vk WHERE cast('42' as now()) = l.sym",
                    55,
                    "there is no matching function `cast` with the argument types: (STRING, TIMESTAMP)"
            );
            assertExceptionNoLeakCheck(
                    "SELECT l.sym, r.vk FROM l JOIN r ON l.sym = r.vk WHERE r.vk = cast('42' as now())",
                    62,
                    "there is no matching function `cast` with the argument types: (STRING, TIMESTAMP)"
            );
            assertExceptionNoLeakCheck(
                    "SELECT l.sym, r_sym.sym FROM l JOIN r_sym ON l.sym = r_sym.sym WHERE l.sym = cast('42' as now())",
                    77,
                    "there is no matching function `cast` with the argument types: (STRING, TIMESTAMP)"
            );
            assertExceptionNoLeakCheck(
                    "SELECT l_str.s, r.vk FROM l_str JOIN r ON l_str.s = r.vk WHERE l_str.s = cast('42' as now())",
                    73,
                    "there is no matching function `cast` with the argument types: (STRING, TIMESTAMP)"
            );

            // BIND_VARIABLE target: unbound and bound INT both fail in FunctionParser (non-constant type arg).
            bindVariableService.clear();
            assertExceptionNoLeakCheck(
                    "SELECT l.sym, r.vk FROM l JOIN r ON l.sym = r.vk WHERE l.sym = cast('42' as ($1))",
                    63,
                    "there is no matching function `cast` with the argument types: (STRING, unknown)"
            );
            bindVariableService.setInt(0, 1);
            assertExceptionNoLeakCheck(
                    "SELECT l.sym, r.vk FROM l JOIN r ON l.sym = r.vk WHERE l.sym = cast('42' as ($1))",
                    63,
                    "there is no matching function `cast` with the argument types: (STRING, INT)"
            );
            bindVariableService.clear();

            // Parenthesized CONSTANT null and malformed :: targets.
            assertExceptionNoLeakCheck(
                    "SELECT l.sym, r.vk FROM l JOIN r ON l.sym = r.vk WHERE l.sym = cast('42' as (null))",
                    63,
                    "there is no matching function `cast` with the argument types: (STRING, NULL)"
            );
            assertExceptionNoLeakCheck(
                    "SELECT l.sym, r.vk FROM l JOIN r ON l.sym = r.vk WHERE l.sym = '42'::now()",
                    69,
                    "type definition is expected"
            );
            assertExceptionNoLeakCheck(
                    "SELECT l.sym, r.vk FROM l JOIN r ON l.sym = r.vk WHERE l.sym = '42'::\"\"",
                    69,
                    "unsupported cast"
            );
            assertExceptionNoLeakCheck(
                    "SELECT l.sym, r.vk FROM l JOIN r ON l.sym = r.vk WHERE l.sym = '42'::dec",
                    69,
                    "unsupported cast"
            );
            assertExceptionNoLeakCheck(
                    "SELECT l.sym, r.vk FROM l JOIN r ON l.sym = r.vk WHERE l.sym = '42'::notatype",
                    69,
                    "unsupported cast"
            );
            assertExceptionNoLeakCheck(
                    "SELECT dec '42'",
                    7,
                    "impossible type cast, invalid type"
            );
            assertQuery("SELECT '42'::decimal(5, 2)")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            cast
                            42.00
                            """);

            // After every failure above, tables and engine still execute valid queries cleanly.
            assertQuery("SELECT l.sym, r.vk FROM l JOIN r ON l.sym = r.vk WHERE l.sym = cast('42' as STRING)")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanContaining("filter: vk='42'")
                    .withBatchPlanContaining("filter: l.sym = '42'", "filter: r.vk = '42'")
                    .returns("""
                            sym\tvk
                            42\t42
                            """);
        });
    }

    @Test
    public void testNumberNotCopiedAcrossTimestampPrecisions() throws Exception {
        // A TIMESTAMP reads a number as microseconds and a TIMESTAMP_NS as nanoseconds, so the copy
        // selected another instant and dropped the row that joins.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE l (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE r (ts TIMESTAMP_NS) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO l VALUES (1_000), (2_000)");
            execute("INSERT INTO r VALUES (1_000), (1_000_000)");
            final String expected = """
                    ts\tts1
                    1970-01-01T00:00:00.001000Z\t1970-01-01T00:00:00.001000000Z
                    """;
            assertQuery("SELECT l.ts, r.ts FROM l JOIN r ON l.ts = r.ts WHERE l.ts = 1_000")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlan("""
                            SelectedRecord
                                Hash Join Light
                                  condition: r.ts=l.ts
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: r
                                    Hash
                                        PageFrame
                                            Row forward scan
                                            Interval forward scan on: l
                                              intervals: [("1970-01-01T00:00:00.001000Z","1970-01-01T00:00:00.001000Z")]
                            """)
                    .withBatchPlan("""
                            ----------------------------------------------
                            | Id | Operation           | Table | Workers |
                            ----------------------------------------------
                            |  0 | Projection          |       |       1 |
                            |* 1 | └─Hash Join         |       |       1 |
                            |  2 |   ├─Table Scan      | r     |       1 |
                            |  3 |   └─Hash Build      |       |       1 |
                            |* 4 |     └─Interval Scan | l     |       1 |
                            ----------------------------------------------
                            
                              0 - columns: [l.ts, r.ts AS ts1]
                              1 - condition: l.ts = r.ts
                              4 - intervals: ts in 1970-01-01T00:00:00.001Z
                            """)
                    .returns(expected);
            assertQuery("SELECT l.ts, r.ts FROM r JOIN l ON r.ts = l.ts WHERE r.ts = 1_000_000")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanNotContaining("Interval forward scan on: l")
                    .withBatchPlanContaining("Table Scan      | l", "Interval Scan | r")
                    .withBatchPlanNotContaining("Interval Scan | l")
                    .returns(expected);
        });
    }

    @Test
    public void testOnFactCopiedOnlyWhereNoStepNullExtendsItsColumn() throws Exception {
        // An ON fact of an INNER step holds for the rows of a later step keyed on its column unless a step between the
        // fact's input and that step NULL-extends the column; a WHERE fact on the same column wins over an ON fact.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE a (k INT)");
            execute("CREATE TABLE b (k INT)");
            execute("CREATE TABLE c (k INT)");
            execute("CREATE TABLE d (k INT)");
            execute("INSERT INTO a VALUES (1), (2)");
            execute("INSERT INTO b VALUES (1)");
            execute("INSERT INTO c VALUES (1), (2)");
            execute("INSERT INTO d VALUES (1), (2), (3)");

            final String expectedK1 = isBatchEngine() ? "filter: d.k = 1" : "filter: k=1";
            final String forbiddenK2 = isBatchEngine() ? "d.k = 2" : "k=2";

            final String leftSql = "SELECT a.k ak, b.k bk, c.k ck, d.k dk FROM a LEFT JOIN b ON b.k = a.k"
                    + " JOIN c ON c.k = a.k AND a.k = 1 JOIN d ON d.k = a.k ORDER BY dk";
            assertQuery(leftSql)
                    .noLeakCheck()
                    .returns("""
                            ak\tbk\tck\tdk
                            1\t1\t1\t1
                            """);
            Assert.assertTrue(scanFilter(leftSql, "d"), scanFilter(leftSql, "d").contains(expectedK1));

            final String rightSql = "SELECT a.k ak, c.k ck, d.k dk FROM a JOIN c ON c.k = a.k AND a.k = 1"
                    + " RIGHT JOIN d ON d.k = a.k ORDER BY dk";
            assertQuery(rightSql)
                    .noLeakCheck()
                    .returns("""
                            ak\tck\tdk
                            1\t1\t1
                            null\tnull\t2
                            null\tnull\t3
                            """);
            Assert.assertFalse(scanFilter(rightSql, "d"), scanFilter(rightSql, "d").contains("filter:"));

            final String whereSql = "SELECT a.k ak, d.k dk FROM a LEFT JOIN b ON b.k = a.k"
                    + " JOIN c ON c.k = a.k AND a.k = 2 JOIN d ON d.k = a.k WHERE a.k = 1";
            assertQuery(whereSql)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("ak\tdk\n");
            final String whereScan = scanFilter(whereSql, "d");
            Assert.assertTrue(whereScan, whereScan.contains(expectedK1));
            // Batch keeps all non-nulling equivalence-class facts (d.k = 1 AND d.k = 2); legacy keeps only the latest one.
            Assert.assertEquals(whereScan, isBatchEngine(), whereScan.contains(forbiddenK2));

            // of two ON facts on one column, the later one stands (batch keeps both valid facts)
            final String onSql = "SELECT a.k ak, d.k dk FROM a LEFT JOIN b ON b.k = a.k"
                    + " JOIN c ON c.k = a.k AND a.k = 2 JOIN d ON d.k = a.k AND a.k = 1";
            assertQuery(onSql)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("ak\tdk\n");
            final String onScan = scanFilter(onSql, "d");
            Assert.assertTrue(onScan, onScan.contains(expectedK1));
            Assert.assertEquals(onScan, isBatchEngine(), onScan.contains(forbiddenK2));

            // the binder derives a.k = a.n from the ON keys after the WHERE conjuncts; with a NULL column it is no fact
            final String derivedSql = "SELECT a.k ak, d.k dk FROM (SELECT k, NULL n FROM a) a JOIN c ON c.k = a.k AND a.n = c.k"
                    + " JOIN d ON d.k = a.k WHERE a.k = 1";
            assertQuery(derivedSql)
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("ak\tdk\n");
            final String derivedScan = scanFilter(derivedSql, "d");
            Assert.assertTrue(derivedScan, derivedScan.contains(expectedK1));
            Assert.assertFalse(derivedScan, derivedScan.contains("null"));
        });
    }

    @Test
    public void testOuterJoinCopiesOnlyConstantThatRejectsNull() throws Exception {
        // The copy onto the input of a RIGHT JOIN holds only when the original predicate drops the rows
        // that the join extends with NULL, and only for a key of one type. A NULL BOOLEAN reads as
        // false, so a.flag = false keeps the r row that no a row matches, which b.flag = false drops.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE a (k INT, flag BOOLEAN)");
            execute("CREATE TABLE b (k INT, flag BOOLEAN)");
            execute("INSERT INTO a VALUES (1, false)");
            execute("INSERT INTO b VALUES (1, false), (3, true)");
            assertQuery("SELECT a.k, b.k FROM a RIGHT JOIN b ON a.k = b.k WHERE a.k = 1")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlan("""
                            SelectedRecord
                                Hash Join Light
                                  condition: b.k=a.k
                                    Async JIT Filter workers: 1
                                      filter: k=1
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: a
                                    Hash
                                        Async JIT Filter workers: 1
                                          filter: k=1
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: b
                            """)
                    .withBatchPlan("""
                            -------------------------------------------
                            | Id | Operation        | Table | Workers |
                            -------------------------------------------
                            |  0 | Projection       |       |       1 |
                            |* 1 | └─Hash Join      |       |       1 |
                            |* 2 |   ├─Table Scan   | a     |       1 |
                            |  3 |   └─Hash Build   |       |       1 |
                            |* 4 |     └─Table Scan | b     |       1 |
                            -------------------------------------------
                            
                              0 - columns: [a.k, b.k AS k1]
                              1 - condition: a.k = b.k
                              2 - filter: a.k = 1
                              4 - filter: b.k = 1
                            """)
                    .returns("""
                            k\tk1
                            1\t1
                            """);
            assertQuery("SELECT a.flag, b.flag FROM a RIGHT JOIN b ON a.flag = b.flag WHERE a.flag = false")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlan("""
                            SelectedRecord
                                Filter filter: a.flag=false
                                    Hash Right Outer Join Light
                                      condition: b.flag=a.flag
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: a
                                        Hash
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: b
                            """)
                    .withBatchPlan("""
                            ----------------------------------------------
                            | Id | Operation           | Table | Workers |
                            ----------------------------------------------
                            |  0 | Projection          |       |       1 |
                            |* 1 | └─Filter            |       |       1 |
                            |* 2 |   └─Hash Right Join |       |       1 |
                            |  3 |     ├─Table Scan    | a     |       1 |
                            |  4 |     └─Hash Build    |       |       1 |
                            |  5 |       └─Table Scan  | b     |       1 |
                            ----------------------------------------------
                            
                              0 - columns: [a.flag, b.flag AS flag1]
                              1 - filter: a.flag = false
                              2 - condition: a.flag = b.flag
                            """)
                    .returns("""
                            flag\tflag1
                            false\tfalse
                            false\ttrue
                            """);
        });
    }

    @Test
    public void testSampleByTimestampCopiedAcrossMatchingPrecision() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE l (x INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE r (val INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO l VALUES
                        (10, '2024-02-20T01:00:00.000000Z'),
                        (20, '2024-02-21T01:00:00.000000Z')
                    """);
            execute("""
                    INSERT INTO r VALUES
                        (100, '2024-02-20T00:00:00.000000Z'),
                        (200, '2024-02-21T00:00:00.000000Z')
                    """);

            // Calendar-aligned SAMPLE BY preserves the TIMESTAMP column type, keeping interval pruning on r.
            assertQuery("""
                    SELECT a.ts, a.v, b.val
                    FROM (SELECT ts, avg(x) v FROM l SAMPLE BY 1d) a
                    JOIN r b ON a.ts = b.ts
                    WHERE a.ts = '2024-02-20'""")
                    .noLeakCheck()
                    .noRandomAccess()
                    .timestamp("ts")
                    .withPlanContaining("Interval forward scan on: r")
                    .withBatchPlanContaining("Interval Scan | r", "intervals: ts in 2024-02-20T00:00:00Z")
                    .returns("""
                            ts\tv\tval
                            2024-02-20T00:00:00.000000Z\t10.0\t100
                            """);

            // Same for TIMESTAMP_NS tables.
            execute("CREATE TABLE l_ns (x INT, ts TIMESTAMP_NS) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE r_ns (val INT, ts TIMESTAMP_NS) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO l_ns VALUES
                        (10, '2024-02-20T01:00:00.000000000Z'),
                        (20, '2024-02-21T01:00:00.000000000Z')
                    """);
            execute("""
                    INSERT INTO r_ns VALUES
                        (100, '2024-02-20T00:00:00.000000000Z'),
                        (200, '2024-02-21T00:00:00.000000000Z')
                    """);
            assertQuery("""
                    SELECT a.ts, a.v, b.val
                    FROM (SELECT ts, avg(x) v FROM l_ns SAMPLE BY 1d) a
                    JOIN r_ns b ON a.ts = b.ts
                    WHERE a.ts = '2024-02-20'""")
                    .noLeakCheck()
                    .noRandomAccess()
                    .timestamp("ts")
                    .withPlanContaining("Interval forward scan on: r_ns")
                    .withBatchPlanContaining("Interval Scan | r_ns", "intervals: ts in 2024-02-20T00:00:00Z")
                    .returns("""
                            ts\tv\tval
                            2024-02-20T00:00:00.000000000Z\t10.0\t100
                            """);

            // Cross-precision SAMPLE BY (TIMESTAMP) joined with TIMESTAMP_NS still blocks numeric pushdown.
            assertQuery("""
                    SELECT a.ts, a.v, b.val
                    FROM (SELECT ts, avg(x) v FROM l SAMPLE BY 1d) a
                    JOIN r_ns b ON a.ts = b.ts
                    WHERE a.ts = 1_708_387_200_000_000""")
                    .noLeakCheck()
                    .noRandomAccess()
                    .timestamp("ts")
                    .withPlanNotContaining("Interval forward scan on: r_ns")
                    .withBatchPlanMatching("Table Scan\\s+\\|\\s+r_ns\\s+\\|")
                    .withBatchPlanNotContaining("Interval Scan | r_ns")
                    .returns("""
                            ts\tv\tval
                            2024-02-20T00:00:00.000000Z\t10.0\t100
                            """);

            // The computed bucket has the precision of r.ts, with a bind variable in it or without, so the filter
            // copies onto r.
            assertQuery("""
                    SELECT a.ts, a.v, b.val
                    FROM (SELECT ts, avg(x) v FROM (SELECT dateadd('h', 0, ts) ts, x FROM l) TIMESTAMP(ts) SAMPLE BY 1d) a
                    JOIN r b ON a.ts = b.ts
                    WHERE a.ts = '2024-02-20'""")
                    .noLeakCheck()
                    .noRandomAccess()
                    .timestamp("ts")
                    .withPlanContaining("Interval forward scan on: r")
                    .withBatchPlanContaining("Interval Scan   | r", "intervals: ts in 2024-02-20T00:00:00Z")
                    .returns("""
                            ts\tv\tval
                            2024-02-20T00:00:00.000000Z\t10.0\t100
                            """);
            bindVariableService.clear();
            bindVariableService.setInt(0, 0);
            assertQuery("""
                    SELECT a.ts, a.v, b.val
                    FROM (SELECT ts, avg(x) v FROM (SELECT dateadd('h', $1, ts) ts, x FROM l) TIMESTAMP(ts) SAMPLE BY 1d) a
                    JOIN r b ON a.ts = b.ts
                    WHERE a.ts = '2024-02-20'""")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanContaining("Interval forward scan on: r")
                    .withBatchPlanContaining("Interval Scan    | r", "intervals: ts in 2024-02-20T00:00:00Z")
                    .returns("""
                            ts\tv\tval
                            2024-02-20T00:00:00.000000Z\t10.0\t100
                            """);
            bindVariableService.clear();
        });
    }

    @Test
    public void testSingleTableSwappedAliasesAndDottedAliasRightJoin() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (v INT, flag BYTE)");
            execute("CREATE TABLE b (k BYTE)");
            execute("INSERT INTO t VALUES (10, 0)");
            execute("INSERT INTO b VALUES (0), (1)");

            final String expectedRight = """
                    k\tk1
                    0\t0
                    0\t1
                    """;
            // Single-table swapped aliases.
            assertQuery("""
                    SELECT sub.k, b.k
                    FROM (SELECT v AS flag, flag AS k FROM t) sub
                    RIGHT JOIN b ON sub.k = b.k
                    WHERE sub.k = 0""")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanNotContaining("filter: k=0", "filter: 0=k")
                    .withBatchPlanContaining("Hash Right Join", "filter: sub.k = 0")
                    .withBatchPlanNotContaining("filter: b.k")
                    .returns(expectedRight);

            // Dotted alias "a.b" colliding with table alias "a" must not strip "a." to resolve "b" (INT).
            assertQuery("""
                    SELECT sub."a.b", b.k
                    FROM (SELECT a.v AS b, a.flag AS "a.b" FROM t a) sub
                    RIGHT JOIN b ON sub."a.b" = b.k
                    WHERE sub."a.b" = 0""")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanNotContaining("filter: k=0", "filter: 0=k")
                    .withBatchPlanContaining("Hash Right Join", "filter: sub.a.b = 0")
                    .withBatchPlanNotContaining("filter: b.k")
                    .returns("""
                            a.b\tk
                            0\t0
                            0\t1
                            """);

            // Positive control for dotted-alias subquery: sub.b is INT and pushes onto b_int.
            execute("CREATE TABLE b_int (k INT)");
            execute("INSERT INTO b_int VALUES (0), (10)");
            assertQuery("""
                    SELECT sub.b, b_int.k
                    FROM (SELECT a.v AS b, a.flag AS "a.b" FROM t a) sub
                    RIGHT JOIN b_int ON sub.b = b_int.k
                    WHERE sub.b = 10""")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanContaining("filter: k=10")
                    .withBatchPlanContaining("filter: v = 10", "filter: b_int.k = 10")
                    .withBatchPlanNotContaining("Hash Right Join")
                    .returns("""
                            b\tk
                            10\t10
                            """);

            // Multi-layer SELECT_MODEL_NONE nested subqueries.
            assertQuery("""
                    SELECT sub.k, b.k
                    FROM (SELECT k FROM (SELECT v AS flag, flag AS k FROM t)) sub
                    RIGHT JOIN b ON sub.k = b.k
                    WHERE sub.k = 0""")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanNotContaining("filter: k=0", "filter: 0=k")
                    .withBatchPlanContaining("Hash Right Join", "filter: sub.k = 0")
                    .withBatchPlanNotContaining("filter: b.k")
                    .returns(expectedRight);

            // View over swapped aliases (exercises view expansion + stacked choose models).
            execute("CREATE VIEW v_swap AS (SELECT v AS flag, flag AS k FROM t)");
            assertQuery("""
                    SELECT v_swap.k, b.k
                    FROM v_swap
                    RIGHT JOIN b ON v_swap.k = b.k
                    WHERE v_swap.k = 0""")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanNotContaining("filter: k=0", "filter: 0=k")
                    .withBatchPlanContaining("Hash Right Join", "filter: v_swap.k = 0")
                    .withBatchPlanNotContaining("filter: b.k")
                    .returns(expectedRight);

            // Shared CTE referenced twice (second reference wraps the model in QueryModelWrapper).
            execute("CREATE TABLE x (id INT, flag BYTE)");
            execute("CREATE TABLE y (id INT, v INT)");
            execute("INSERT INTO x VALUES (1, 0)");
            execute("INSERT INTO y VALUES (1, 10)");
            assertQuery("""
                    WITH c AS (SELECT y.v AS flag, x.flag AS k FROM x JOIN y ON x.id = y.id)
                    SELECT c2.k, b.k
                    FROM c c1
                    JOIN c c2 ON c1.k = c2.k
                    RIGHT JOIN b ON c2.k = b.k
                    WHERE c2.k = 0""")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanNotContaining("filter: k=0", "filter: 0=k")
                    .withBatchPlanContaining("Hash Right Join", "filter: c2.k = 0")
                    .withBatchPlanNotContaining("filter: b.k")
                    .returns(expectedRight);
        });
    }

    @Test
    public void testSwappedIntSymbolWithComputedVarchar() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t1 (k INT, sym SYMBOL)");
            execute("CREATE TABLE b_vk (vk VARCHAR)");
            execute("CREATE TABLE b_int (k INT)");
            execute("INSERT INTO t1 VALUES (42, '42')");
            execute("INSERT INTO b_vk VALUES ('42'), ('s2')");
            execute("INSERT INTO b_int VALUES (42), (99)");

            // sub.k is SYMBOL (swapped with k INT); numeric filter must not copy onto computed VARCHAR
            // (which would fail with ImplicitCastException on 's2').
            assertQuery("""
                    SELECT sub.k, b.vk
                    FROM (SELECT k AS sym, sym AS k FROM t1) sub
                    JOIN (SELECT concat(vk, '') vk FROM b_vk) b ON sub.k = b.vk
                    WHERE sub.k = 42""")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanNotContaining("filter: vk=42", "filter: 42=vk", "concat(vk,'')=42")
                    .withBatchPlanContaining("filter: sym = 42")
                    .withBatchPlanNotContaining("concat(vk, '') = 42")
                    .returns("""
                            k\tvk
                            42\t42
                            """);

            // Positive control: sub.sym is INT, so WHERE sub.sym = 42 copies onto b_int.k (INT).
            assertQuery("""
                    SELECT sub.sym, b_int.k
                    FROM (SELECT k AS sym, sym AS k FROM t1) sub
                    JOIN b_int ON sub.sym = b_int.k
                    WHERE sub.sym = 42""")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanContaining("filter: k=42")
                    .withBatchPlanContaining("filter: k = 42", "filter: b_int.k = 42")
                    .returns("""
                            sym\tk
                            42\t42
                            """);
        });
    }

    @Test
    public void testSwappedTimestampAliasesAndSampleByJoinSubquery() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t1 (ts TIMESTAMP, ts_ns TIMESTAMP_NS)");
            execute("CREATE TABLE r_us (ts TIMESTAMP)");
            execute("CREATE TABLE r_ns (ts TIMESTAMP_NS)");
            execute("INSERT INTO t1 VALUES (0, 1_000_000), (0, 60_000_000_000)");
            execute("INSERT INTO r_us VALUES (1_000), (60_000_000)");
            execute("INSERT INTO r_ns VALUES (1_000_000), (60_000_000_000)");

            // Swapped TIMESTAMP / TIMESTAMP_NS: numeric filter on r_us (us) must not push onto sub.ts (ns).
            assertQuery("""
                    SELECT sub.ts, r_us.ts
                    FROM r_us
                    JOIN (SELECT ts AS ts_ns, ts_ns AS ts FROM t1) sub ON sub.ts = r_us.ts
                    WHERE r_us.ts = 1_000""")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanNotContaining("filter: ts_ns=1000", "filter: 1000=ts_ns")
                    .withBatchPlanContaining("filter: r_us.ts = 1000")
                    .withBatchPlanNotContaining("filter: ts_ns")
                    .returns("""
                            ts\tts1
                            1970-01-01T00:00:00.001000000Z\t1970-01-01T00:00:00.001000Z
                            """);

            // Positive control: matching TIMESTAMP_NS precision pushes onto t1.ts_ns.
            assertQuery("""
                    SELECT sub.ts, r_ns.ts
                    FROM r_ns
                    JOIN (SELECT ts AS ts_ns, ts_ns AS ts FROM t1) sub ON sub.ts = r_ns.ts
                    WHERE r_ns.ts = 1_000_000""")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanContaining("filter: 1000000=ts_ns")
                    .withBatchPlanContaining("filter: r_ns.ts = 1000000", "filter: ts_ns = 1000000")
                    .returns("""
                            ts\tts1
                            1970-01-01T00:00:00.001000000Z\t1970-01-01T00:00:00.001000000Z
                            """);

            final String expectedSampleByUs = """
                    ts\tts1
                    1970-01-01T00:01:00.000000000Z\t1970-01-01T00:01:00.000000Z
                    """;
            final String expectedSampleByNs = """
                    ts\tts1
                    1970-01-01T00:01:00.000000000Z\t1970-01-01T00:01:00.000000000Z
                    """;
            // SAMPLE BY over swapped timestamps: a.ts is TIMESTAMP_NS, so filter does not push onto r_us (us)
            // and does push onto r_ns (ns).
            assertQuery("""
                    SELECT a.ts, r_us.ts
                    FROM (SELECT ts, count() c FROM (SELECT ts AS ts_ns, ts_ns AS ts FROM t1) TIMESTAMP(ts) SAMPLE BY 1m) a
                    JOIN r_us ON a.ts = r_us.ts
                    WHERE a.ts = 60_000_000_000""")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanNotContaining("60000000000=ts", "Async JIT Filter")
                    .withBatchPlanNotContaining("filter: r_us.ts")
                    .returns(expectedSampleByUs);

            assertQuery("""
                    SELECT a.ts, r_ns.ts
                    FROM (SELECT ts, count() c FROM (SELECT ts AS ts_ns, ts_ns AS ts FROM t1) TIMESTAMP(ts) SAMPLE BY 1m) a
                    JOIN r_ns ON a.ts = r_ns.ts
                    WHERE a.ts = 60_000_000_000""")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanContaining("Async JIT Filter workers: 1\n              filter: ts=60000000000L")
                    .withBatchPlanContaining("filter: r_ns.ts = 60000000000")
                    .returns(expectedSampleByNs);

            // SAMPLE BY over join subquery (runs before resolveJoinColumns): second branch y.ts is TIMESTAMP_NS
            // while first branch x.ts is TIMESTAMP.
            execute("CREATE TABLE x (id INT, ts TIMESTAMP)");
            execute("CREATE TABLE y (id INT, ts TIMESTAMP_NS)");
            execute("INSERT INTO x VALUES (1, 0)");
            execute("INSERT INTO y VALUES (1, 60_000_000_000)");

            // Unquoted table name qualifier y.ts.
            assertQuery("""
                    SELECT a.ts, r_us.ts
                    FROM (
                        SELECT ts, count() c
                        FROM (SELECT y.ts AS ts FROM x JOIN y ON x.id = y.id) TIMESTAMP(ts)
                        SAMPLE BY 1m
                    ) a
                    JOIN r_us ON a.ts = r_us.ts
                    WHERE a.ts = 60_000_000_000""")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanNotContaining("60000000000=ts", "Async JIT Filter")
                    .withBatchPlanNotContaining("filter: r_us.ts")
                    .returns(expectedSampleByUs);

            assertQuery("""
                    SELECT a.ts, r_ns.ts
                    FROM (
                        SELECT ts, count() c
                        FROM (SELECT y.ts AS ts FROM x JOIN y ON x.id = y.id) TIMESTAMP(ts)
                        SAMPLE BY 1m
                    ) a
                    JOIN r_ns ON a.ts = r_ns.ts
                    WHERE a.ts = 60_000_000_000""")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanContaining("Async JIT Filter workers: 1\n              filter: ts=60000000000L")
                    .withBatchPlanContaining("filter: r_ns.ts = 60000000000")
                    .returns(expectedSampleByNs);

            // Quoted table alias qualifier "y t".ts.
            assertQuery("""
                    SELECT a.ts, r_us.ts
                    FROM (
                        SELECT ts, count() c
                        FROM (SELECT "y t".ts AS ts FROM x JOIN y "y t" ON x.id = "y t".id) TIMESTAMP(ts)
                        SAMPLE BY 1m
                    ) a
                    JOIN r_us ON a.ts = r_us.ts
                    WHERE a.ts = 60_000_000_000""")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanNotContaining("60000000000=ts", "Async JIT Filter")
                    .withBatchPlanNotContaining("filter: r_us.ts")
                    .returns(expectedSampleByUs);

            assertQuery("""
                    SELECT a.ts, r_ns.ts
                    FROM (
                        SELECT ts, count() c
                        FROM (SELECT "y t".ts AS ts FROM x JOIN y "y t" ON x.id = "y t".id) TIMESTAMP(ts)
                        SAMPLE BY 1m
                    ) a
                    JOIN r_ns ON a.ts = r_ns.ts
                    WHERE a.ts = 60_000_000_000""")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanContaining("Async JIT Filter workers: 1\n              filter: ts=60000000000L")
                    .withBatchPlanContaining("filter: r_ns.ts = 60000000000")
                    .returns(expectedSampleByNs);

            // Second join branch is a subquery (joinColumn == null before resolveJoinColumns): must return -1
            // instead of falling back to x.ts (TIMESTAMP) and dropping the row.
            assertQuery("""
                    SELECT a.ts, r_us.ts
                    FROM (
                        SELECT ts, count() c
                        FROM (SELECT y_sub.ts AS ts FROM x JOIN (SELECT id, ts FROM y) y_sub ON x.id = y_sub.id) TIMESTAMP(ts)
                        SAMPLE BY 1m
                    ) a
                    JOIN r_us ON a.ts = r_us.ts
                    WHERE a.ts = 60_000_000_000""")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanNotContaining("60000000000=ts", "Async JIT Filter")
                    .withBatchPlanNotContaining("filter: r_us.ts")
                    .returns(expectedSampleByUs);

            // Unqualified timestamp from a subquery second branch (neither branch has ts in aliasToColumnMap
            // before resolveJoinColumns): column resolves to null -> getQueryColumnType returns -1.
            execute("CREATE TABLE x_no_ts (id INT)");
            execute("INSERT INTO x_no_ts VALUES (1)");
            assertQuery("""
                    SELECT a.ts, r_us.ts
                    FROM (
                        SELECT ts, count() c
                        FROM (SELECT ts FROM x_no_ts JOIN (SELECT id, ts FROM y) y_sub ON x_no_ts.id = y_sub.id) TIMESTAMP(ts)
                        SAMPLE BY 1m
                    ) a
                    JOIN r_us ON a.ts = r_us.ts
                    WHERE a.ts = 60_000_000_000""")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanNotContaining("60000000000=ts", "Async JIT Filter")
                    .withBatchPlanNotContaining("filter: r_us.ts")
                    .returns(expectedSampleByUs);

            // Unaliased first-branch subquery (aliasExpr == null) joined with y: must skip the null aliasExpr
            // and resolve y.ts as TIMESTAMP_NS (blocking pushdown onto r_us, pushing onto r_ns).
            assertQuery("""
                    SELECT a.ts, r_us.ts
                    FROM (
                        SELECT ts, count() c
                        FROM (SELECT y.ts AS ts FROM (SELECT id xid FROM x) JOIN y ON xid = y.id) TIMESTAMP(ts)
                        SAMPLE BY 1m
                    ) a
                    JOIN r_us ON a.ts = r_us.ts
                    WHERE a.ts = 60_000_000_000""")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanNotContaining("60000000000=ts", "Async JIT Filter")
                    .withBatchPlanNotContaining("filter: r_us.ts")
                    .returns(expectedSampleByUs);

            assertQuery("""
                    SELECT a.ts, r_ns.ts
                    FROM (
                        SELECT ts, count() c
                        FROM (SELECT y.ts AS ts FROM (SELECT id xid FROM x) JOIN y ON xid = y.id) TIMESTAMP(ts)
                        SAMPLE BY 1m
                    ) a
                    JOIN r_ns ON a.ts = r_ns.ts
                    WHERE a.ts = 60_000_000_000""")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanContaining("Async JIT Filter workers: 1\n              filter: ts=60000000000L")
                    .withBatchPlanContaining("filter: r_ns.ts = 60000000000")
                    .returns(expectedSampleByNs);

            // Ambiguous unqualified column and duplicate table alias in SAMPLE BY join subquery return -1
            // during rewriteSampleBy() and still report the expected SqlException in resolveJoinColumns().
            assertExceptionNoLeakCheck(
                    "SELECT ts, count() c FROM (SELECT ts FROM x JOIN y ON x.id = y.id) TIMESTAMP(ts) SAMPLE BY 1m",
                    34,
                    "Ambiguous column [name=ts]"
            );
            assertExceptionNoLeakCheck(
                    "SELECT ts, count() c FROM (SELECT dup.ts AS ts FROM x dup JOIN y dup ON dup.id = dup.id) TIMESTAMP(ts) SAMPLE BY 1m",
                    65,
                    "Duplicate table or alias: dup"
            );
        });
    }

    @Test
    public void testTextCastAndCurrentUserCopiedAcrossTextKey() throws Exception {
        assertMemoryLeak(() -> {
            createSymbolVarcharTables();
            execute("CREATE TABLE r_sym (sym SYMBOL INDEX)");
            execute("INSERT INTO r_sym VALUES ('42'), ('s2'), ('042'), ('x')");

            final String expected = """
                    sym\tvk
                    42\t42
                    """;
            // Explicit casts to text types copy across SYMBOL = VARCHAR and SYMBOL = SYMBOL keys.
            for (String expr : new String[]{"'42'::VARCHAR", "cast('42' as STRING)", "'42'::SYMBOL", "42::VARCHAR"}) {
                assertQuery("SELECT l.sym, r.vk FROM l JOIN r ON l.sym = r.vk WHERE l.sym = " + expr)
                        .noLeakCheck()
                        .noRandomAccess()
                        .withPlanContaining("filter: vk='42'")
                        .withBatchPlanContaining("filter: l.sym = '42'", "filter: r.vk = '42'")
                        .returns(expected);
                assertQuery("SELECT l.sym, r_sym.sym FROM l JOIN r_sym ON l.sym = r_sym.sym WHERE l.sym = " + expr)
                        .noLeakCheck()
                        .noRandomAccess()
                        .withPlanContaining("Index forward scan on: sym deferred: true\n                  filter: sym='42'")
                        .withBatchPlanContaining("Index Scan", "r_sym", "keys: sym = '42'")
                        .returns("""
                                sym\tsym1
                                42\t42
                                """);
            }

            // Cast to CHAR copies as text without throwing on non-numeric rows.
            assertQuery("SELECT l.sym, r.vk FROM l JOIN r ON l.sym = r.vk WHERE l.sym = 'x'::CHAR")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanContaining("filter: vk='x'")
                    .withBatchPlanContaining("filter: l.sym = 'x'", "filter: r.vk = 'x'")
                    .returns("sym\tvk\n");

            // Cast of a bind variable to VARCHAR copies even when the bind variable is INT.
            bindVariableService.clear();
            bindVariableService.setInt(0, 42);
            assertQuery("SELECT l.sym, r.vk FROM l JOIN r ON l.sym = r.vk WHERE l.sym = $1::VARCHAR")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanContaining("filter: vk=$0::int::varchar")
                    .withBatchPlanContaining("filter: l.sym = $1::VARCHAR", "filter: r.vk = $1::VARCHAR")
                    .returns(expected);

            // Runtime-constant text functions current_user() and session_user() copy onto the slave.
            for (String fn : new String[]{"current_user()", "session_user()"}) {
                assertQuery("SELECT l.sym, r.vk FROM l JOIN r ON l.sym = r.vk WHERE l.sym = " + fn)
                        .noLeakCheck()
                        .noRandomAccess()
                        .withPlanContaining("filter: " + fn + "=vk")
                        .withBatchPlanContaining("filter: l.sym = " + fn, "filter: r.vk = " + fn)
                        .returns("sym\tvk\n");
            }

            // Cast to a non-text type (INT) and non-text runtime constant (now()) do not copy onto VARCHAR.
            assertQuery("SELECT l.sym, r.vk FROM l JOIN r ON l.sym = r.vk WHERE l.sym = 42::INT")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanNotContaining("filter: vk", "=vk")
                    .withBatchPlanContaining("filter: l.sym = 42")
                    .withBatchPlanNotContaining("filter: r.vk")
                    .returns(expected);
            execute("CREATE TABLE l_ts_sym (sym SYMBOL)");
            execute("INSERT INTO l_ts_sym VALUES ('2024-01-01T00:00:00.000000Z')");
            assertQuery("SELECT l_ts_sym.sym, r.vk FROM l_ts_sym JOIN r ON l_ts_sym.sym = r.vk WHERE l_ts_sym.sym = now()")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanNotContaining("filter: vk", "=vk")
                    .withBatchPlanContaining("filter: l_ts_sym.sym = now()")
                    .withBatchPlanNotContaining("filter: r.vk")
                    .returns("sym\tvk\n");

            // NULL::VARCHAR does not copy across a RIGHT JOIN (does not reject NULL).
            assertQuery("SELECT l.sym, r.vk FROM l RIGHT JOIN r ON l.sym = r.vk WHERE l.sym = NULL::VARCHAR")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanNotContaining("filter: vk", "=vk")
                    .withBatchPlanContaining("Hash Right Join", "filter: l.sym = null")
                    .withBatchPlanNotContaining("filter: r.vk")
                    .returns("""
                            sym\tvk
                            \ts2
                            \t042
                            """);
        });
    }

    @Test
    public void testTimestampConstantNotCopiedBetweenSymbolKeys() throws Exception {
        // A SYMBOL converts itself to the TIMESTAMP it compares with, so the copy failed on r.sym = 'x',
        // which no l row matches.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE l (sym SYMBOL)");
            execute("CREATE TABLE r (sym SYMBOL)");
            execute("INSERT INTO l VALUES ('2024-01-01T00:00:00.000000Z'), ('2024-01-02T00:00:00.000000Z')");
            execute("INSERT INTO r VALUES ('2024-01-01T00:00:00.000000Z'), ('x')");
            assertQuery("SELECT l.sym, r.sym FROM l JOIN r ON l.sym = r.sym WHERE l.sym = '2024-01-01'::TIMESTAMP")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlan("""
                            SelectedRecord
                                Hash Join Light
                                  condition: r.sym=l.sym
                                  symbolKeyJoin: true
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: r
                                    Hash
                                        Async Filter workers: 1
                                          filter: sym=2024-01-01T00:00:00.000000Z
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: l
                            """)
                    .withBatchPlan("""
                            -------------------------------------------
                            | Id | Operation        | Table | Workers |
                            -------------------------------------------
                            |  0 | Projection       |       |       1 |
                            |* 1 | └─Hash Join      |       |       1 |
                            |  2 |   ├─Table Scan   | r     |       1 |
                            |  3 |   └─Hash Build   |       |       1 |
                            |* 4 |     └─Table Scan | l     |       1 |
                            -------------------------------------------
                            
                              0 - columns: [l.sym, r.sym AS sym1]
                              1 - condition: l.sym = r.sym
                              4 - filter: l.sym = 1704067200000000::TIMESTAMP
                            """)
                    .returns("""
                            sym\tsym1
                            2024-01-01T00:00:00.000000Z\t2024-01-01T00:00:00.000000Z
                            """);
        });
    }

    @Test
    public void testUnnestUnresolvedColumnTypeRightJoin() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE d (v INT, payload VARCHAR)");
            execute("CREATE TABLE b (k SHORT)");
            execute("INSERT INTO d VALUES (10, '[{\"k\":0}]')");
            execute("INSERT INTO b VALUES (0), (1)");

            // UNNEST produces a nested == null model with columnType == -1; colliding alias d.v AS k must not
            // cause sub.k_out (from u.k) to resolve as INT and push k=0 onto b.
            assertQuery("""
                    SELECT sub.k_out, b.k
                    FROM (
                        SELECT d.v AS k, u.k AS k_out
                        FROM d
                        CROSS JOIN UNNEST(d.payload COLUMNS(k SHORT)) u
                    ) sub
                    RIGHT JOIN b ON sub.k_out = b.k
                    WHERE sub.k_out = 0""")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanNotContaining("filter: k=0", "filter: 0=k")
                    .withBatchPlanContaining("Hash Right Join", "filter: sub.k_out = 0")
                    .withBatchPlanNotContaining("filter: b.k")
                    .returns("""
                            k_out\tk
                            0\t0
                            0\t1
                            """);
        });
    }

    // l.sym = 42 holds for one l row, which joins with one r row; r.vk = 's2' fails to convert to INT, and
    // r.vk = '042' converts to 42. The r rows precede the l rows, for the ASOF and LT JOIN to find them.
    // the filter of the table scan, when it has one
    private static String scanFilter(String sql, String table) throws SqlException {
        sink.clear();
        printSql("EXPLAIN " + sql);
        final String plan = sink.toString();
        if (isBatchEngine()) {
            final String[] lines = plan.split("\n");
            String scanId = null;
            for (String line : lines) {
                if (!line.startsWith("|")) {
                    continue;
                }
                final String[] cols = line.split("\\|");
                if (cols.length >= 4 && cols[2].contains("Scan") && cols[3].trim().equals(table)) {
                    scanId = cols[1].replace("*", "").trim();
                    break;
                }
            }
            Assert.assertNotNull(plan, scanId);
            final String prefix = scanId + " - ";
            final StringBuilder detail = new StringBuilder();
            for (String line : lines) {
                if (line.trim().startsWith(prefix)) {
                    detail.append(line).append('\n');
                }
            }
            return detail.toString();
        }
        final int scan = plan.indexOf("Frame forward scan on: " + table + '\n');
        Assert.assertTrue(plan, scan > -1);
        int start = scan;
        for (int i = 0; i < 4; i++) {
            start = plan.lastIndexOf('\n', start - 1);
        }
        return plan.substring(start + 1, scan);
    }

    private static void createSymbolVarcharTables() throws Exception {
        execute("CREATE TABLE l (sym SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
        execute("CREATE TABLE r (vk VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
        execute("""
                INSERT INTO l VALUES
                    ('42', '2024-01-02T00:00:00.000000Z'),
                    ('s1', '2024-01-02T01:00:00.000000Z')
                """);
        execute("""
                INSERT INTO r VALUES
                    ('42', '2024-01-01T00:00:00.000000Z'),
                    ('s2', '2024-01-01T01:00:00.000000Z'),
                    ('042', '2024-01-01T02:00:00.000000Z')
                """);
    }

    private void assertFusedAndOrdinary(String query, String expected) throws Exception {
        try {
            for (boolean isFused : new boolean[]{true, false}) {
                sqlExecutionContext.setParallelHashJoinGroupByEnabled(isFused);
                final String operator = "Hash Join Group By";
                if (isFused) {
                    assertQuery(query).noLeakCheck().noRandomAccess().expectSize()
                            .withPlanContaining(operator)
                            .withBatchPlanContaining("Group By", "Hash Join", "filter: l.lk != 102 AND l.sym = -42")
                            .withBatchPlanNotContaining("r.vk = -42")
                            .returns(expected);
                } else {
                    assertQuery(query).noLeakCheck().noRandomAccess().expectSize()
                            .withPlanNotContaining(operator)
                            .withBatchPlanContaining("Group By", "Hash Join", "filter: l.lk != 102 AND l.sym = -42")
                            .withBatchPlanNotContaining("r.vk = -42")
                            .returns(expected);
                }
            }
        } finally {
            sqlExecutionContext.setParallelHashJoinGroupByEnabled(configuration.isSqlParallelHashJoinGroupByEnabled());
        }
    }
}
