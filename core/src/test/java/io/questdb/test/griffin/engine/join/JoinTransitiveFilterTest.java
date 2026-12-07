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
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.std.str.Utf8String;
import io.questdb.test.AbstractCairoTest;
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
            assertQuery(named).noLeakCheck().noRandomAccess().withPlanContaining("filter: :v::string=vk").returns(expected);
            bindVariableService.clear();
            bindVariableService.setVarchar("v", new Utf8String("42"));
            assertQuery(named).noLeakCheck().noRandomAccess().withPlanContaining("filter: vk=:v::varchar").returns(expected);

            // A CHAR compares as text too; no row holds 'x'.
            bindVariableService.clear();
            bindVariableService.setChar("v", 'x');
            assertQuery(named).noLeakCheck().noRandomAccess().withPlanContaining("filter: :v::char=vk").returns("sym\tvk\n");

            // An INT converts the VARCHAR, which fails on 's2', so the copy stays out.
            bindVariableService.clear();
            bindVariableService.setInt("v", 42);
            assertQuery(named).noLeakCheck().noRandomAccess().withPlanNotContaining("filter: vk", "=vk").returns(expected);

            // An indexed bind variable without a type takes STRING from the comparison with a text column.
            final String indexed = "SELECT l.sym, r.vk FROM l JOIN r ON l.sym = r.vk WHERE l.sym = $1";
            bindVariableService.clear();
            assertQuery(indexed).noLeakCheck().assertsPlanContaining("filter: $0::string=vk");
            bindVariableService.clear();
            bindVariableService.setStr(0, "42");
            assertQuery(indexed).noLeakCheck().noRandomAccess().withPlanContaining("filter: $0::string=vk").returns(expected);
            bindVariableService.clear();
            bindVariableService.setLong(0, 42);
            assertQuery(indexed).noLeakCheck().noRandomAccess().withPlanNotContaining("filter: vk", "=vk").returns(expected);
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
                    .returns("""
                            k\tk1
                            1\t1
                            """);

            // Two timestamps of one precision read a number in the same unit.
            assertQuery("SELECT l.ts, r.ts FROM l JOIN r ON l.ts = r.ts WHERE l.ts = 1_704_067_200_000_000")
                    .noLeakCheck()
                    .noRandomAccess()
                    .timestamp("ts")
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
                    .returns("""
                            ts\tts1
                            2024-01-01T00:00:00.000000Z\t2024-01-01T00:00:00.000000Z
                            """);

            // Every text type compares with a text literal, a STRING or a CHAR, as text.
            assertQuery("SELECT l.sym, r.vk FROM l JOIN r ON l.sym = r.vk WHERE l.sym = 's2'")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanContaining("filter: sym='s2'", "filter: vk='s2'")
                    .returns("""
                            sym\tvk
                            s2\ts2
                            """);
            assertQuery("SELECT l.sym, r.vk FROM l JOIN r ON l.sym = r.vk WHERE l.sym = 'x'")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanContaining("filter: sym='x'", "filter: vk='x'")
                    .returns("sym\tvk\n");

            // A regular expression matches the text of every text type the same way.
            assertQuery("SELECT l.sym, r.vk FROM l JOIN r ON l.sym = r.vk WHERE l.sym ~ '4'")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanContaining("filter: sym ~ 4", "filter: vk ~ 4")
                    .returns("""
                            sym\tvk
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
                                  condition: k=a.k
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
                    .returns("""
                            k\tk1
                            1\t1
                            """);

            // Two computed columns may be of any type.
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
                                        VirtualRecord
                                          functions: [k+0]
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: r
                            """)
                    .returns("""
                            k\tk1
                            1\t1
                            """);

            // A text column pairs with a computed text column of any text type: only a text literal
            // copies. The STRING that concat() returns converts itself to INT, and '-042' matches -42,
            // while the SYMBOL would compare as the text '-42'.
            assertQuery("SELECT a.vk, b.sym FROM (SELECT concat(vk, '') vk FROM l) a JOIN r b ON a.vk = b.sym WHERE a.vk = -42")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanNotContaining("filter: sym", "=sym")
                    .returns("""
                            vk\tsym
                            -042\t-042
                            """);
            assertQuery("SELECT a.vk, b.sym FROM (SELECT concat(vk, '') vk FROM l) a JOIN r b ON a.vk = b.sym WHERE a.vk = '7'")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanContaining("filter: sym='7'")
                    .returns("vk\tsym\n");

            // A timestamp pairs with a computed timestamp of either precision, so nothing copies.
            assertQuery("SELECT a.ts, b.ts FROM l a JOIN (SELECT dateadd('h', 0, ts) ts FROM r) b ON a.ts = b.ts WHERE a.ts = '2024-01-01'")
                    .noLeakCheck()
                    .noRandomAccess()
                    .timestamp("ts")
                    .withPlan("""
                            SelectedRecord
                                Hash Join Light
                                  condition: b.ts=a.ts
                                    PageFrame
                                        Row forward scan
                                        Interval forward scan on: l
                                          intervals: [("2024-01-01T00:00:00.000000Z","2024-01-01T00:00:00.000000Z")]
                                    Hash
                                        VirtualRecord
                                          functions: [dateadd('h',0,ts)]
                                            PageFrame
                                                Row forward scan
                                                Frame forward scan on: r
                            """)
                    .returns("""
                            ts\tts1
                            2024-01-01T00:00:00.000000Z\t2024-01-01T00:00:00.000000Z
                            """);
            assertQuery("SELECT a.ts, b.ts FROM (SELECT dateadd('h', 0, ts) ts FROM l) a JOIN r b ON a.ts = b.ts WHERE a.ts = '2024-01-01'")
                    .noLeakCheck()
                    .noRandomAccess()
                    .timestamp("ts")
                    .withPlanNotContaining("Interval forward scan on: r")
                    .returns("""
                            ts\tts1
                            2024-01-01T00:00:00.000000Z\t2024-01-01T00:00:00.000000Z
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
                                    "        Async Filter workers: 1\n" +
                                    "          filter: " + lc + "=-42\n" +
                                    "            PageFrame\n" +
                                    "                Row forward scan\n" +
                                    "                Frame forward scan on: l\n" +
                                    "        Hash\n" +
                                    "            PageFrame\n" +
                                    "                Row forward scan\n" +
                                    "                Frame forward scan on: r\n")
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
                                "        Async JIT Filter workers: 1\n" +
                                "          filter: sym='-42'\n" +
                                "            PageFrame\n" +
                                "                Row forward scan\n" +
                                "                Frame forward scan on: l\n" +
                                "        Hash\n" +
                                "            PageFrame\n" +
                                "                Row forward scan\n" +
                                "                Frame forward scan on: r\n")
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
                        .returns(expected);
            }
            // The r rows precede the l rows, so ASOF and LT JOIN find the r row of the key.
            for (String joinType : new String[]{"ASOF JOIN", "LT JOIN"}) {
                assertQuery("SELECT l.sym, r.vk FROM l " + joinType + " r ON l.sym = r.vk WHERE l.sym = 42")
                        .noLeakCheck()
                        .inferRandomAccess()
                        .withPlanNotContaining("filter: vk", "=vk")
                        .returns(expected);
            }
            // The predicate on the projection of a join reaches the join through the sub-query.
            assertQuery("SELECT * FROM (SELECT l.sym AS k, r.vk FROM l JOIN r ON l.sym = r.vk) WHERE k = 42")
                    .noLeakCheck()
                    .noRandomAccess()
                    .withPlanNotContaining("filter: vk", "=vk")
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
                        .returns("""
                                x\tsym
                                -042\t-042
                                """);
            }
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
                    .timestamp("ts")
                    .withPlan("""
                            SelectedRecord
                                Hash Join Light
                                  condition: r.ts=l.ts
                                    PageFrame
                                        Row forward scan
                                        Interval forward scan on: l
                                          intervals: [("1970-01-01T00:00:00.001000Z","1970-01-01T00:00:00.001000Z")]
                                    Hash
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: r
                            """)
                    .returns(expected);
            assertQuery("SELECT l.ts, r.ts FROM r JOIN l ON r.ts = l.ts WHERE r.ts = 1_000_000")
                    .noLeakCheck()
                    .noRandomAccess()
                    .timestamp("ts1")
                    .withPlanNotContaining("Interval forward scan on: l")
                    .returns(expected);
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
                                Filter filter: a.k=1
                                    Hash Right Outer Join Light
                                      condition: b.k=a.k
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
                    .returns("""
                            flag\tflag1
                            false\tfalse
                            false\ttrue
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
                                    Async Filter workers: 1
                                      filter: sym=2024-01-01T00:00:00.000000Z
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: l
                                    Hash
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: r
                            """)
                    .returns("""
                            sym\tsym1
                            2024-01-01T00:00:00.000000Z\t2024-01-01T00:00:00.000000Z
                            """);
        });
    }

    private void assertFusedAndOrdinary(String query, String expected) throws Exception {
        try {
            for (boolean isFused : new boolean[]{true, false}) {
                sqlExecutionContext.setParallelHashJoinGroupByEnabled(isFused);
                final String operator = "Hash Join Group By";
                if (isFused) {
                    assertQuery(query).noLeakCheck().noRandomAccess().expectSize().withPlanContaining(operator).returns(expected);
                } else {
                    assertQuery(query).noLeakCheck().noRandomAccess().expectSize().withPlanNotContaining(operator).returns(expected);
                }
            }
        } finally {
            sqlExecutionContext.setParallelHashJoinGroupByEnabled(configuration.isSqlParallelHashJoinGroupByEnabled());
        }
    }

    // l.sym = 42 holds for one l row, which joins with one r row; r.vk = 's2' fails to convert to INT, and
    // r.vk = '042' converts to 42. The r rows precede the l rows, for the ASOF and LT JOIN to find them.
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
}
