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

package io.questdb.test.griffin.engine;


import io.questdb.PropertyKey;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.ImplicitCastException;
import io.questdb.cairo.MicrosTimestampDriver;
import io.questdb.cairo.NanosTimestampDriver;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TimestampDriver;
import io.questdb.cairo.sql.BindVariableService;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.cast.CastStrToSymbolFunctionFactory;
import io.questdb.griffin.engine.functions.test.TestMatchFunctionFactory;
import io.questdb.griffin.engine.groupby.vect.GroupByVectorAggregateJob;
import io.questdb.griffin.engine.table.VirtualRecordCursorFactory;
import io.questdb.griffin.engine.union.UnionSymbolCastRecordCursorFactory;
import io.questdb.griffin.plan.logical.SetOperationCasts;
import io.questdb.mp.SOCountDownLatch;
import io.questdb.std.FilesFacade;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.Utf8String;
import io.questdb.std.str.Utf8s;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.cairo.DefaultTestCairoConfiguration;
import io.questdb.test.std.TestFilesFacadeImpl;
import io.questdb.test.tools.BindVarTuple;
import io.questdb.test.tools.BindVariableTestSetter;
import io.questdb.test.tools.TestUtils;

import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.IntFunction;

import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;
import org.junit.Assert;
import org.junit.Ignore;
import org.junit.Test;

public class SqlCodeGeneratorTest extends AbstractCairoTest {

    @Test
    public void testAliasedColumnFollowedByWildcard() throws Exception {
        assertQuery("select k as k1, * from x")
                .ddl("create table x as " +
                        "(" +
                        "  select" +
                        "    rnd_double(0)*100 a," +
                        "    timestamp_sequence(0, 10000) k" +
                        "  from long_sequence(3)" +
                        ") timestamp(k)")
                .timestamp("k")
                .expectSize()
                .returns("""
                        k1\ta\tk
                        1970-01-01T00:00:00.000000Z\t80.43224099968394\t1970-01-01T00:00:00.000000Z
                        1970-01-01T00:00:00.010000Z\t8.486964232560668\t1970-01-01T00:00:00.010000Z
                        1970-01-01T00:00:00.020000Z\t8.43832076262595\t1970-01-01T00:00:00.020000Z
                        """);
    }

    @Test
    public void testAliasedColumnFollowedByWildcardInJoinQuery() throws Exception {
        assertQuery("select x1.k col_k, x1.*, x2.k col_k1 from x x1 join x x2 on x1.a = x2.a")
                .ddl("create table x as " +
                        "(" +
                        "  select" +
                        "    rnd_long() a," +
                        "    timestamp_sequence(0, 10000) k" +
                        "  from long_sequence(3)" +
                        ") timestamp(k)")
                .noRandomAccess()
                .returns("""
                        col_k\ta\tk\tcol_k1
                        1970-01-01T00:00:00.000000Z\t4689592037643856\t1970-01-01T00:00:00.000000Z\t1970-01-01T00:00:00.000000Z
                        1970-01-01T00:00:00.010000Z\t4729996258992366\t1970-01-01T00:00:00.010000Z\t1970-01-01T00:00:00.010000Z
                        1970-01-01T00:00:00.020000Z\t7746536061816329025\t1970-01-01T00:00:00.020000Z\t1970-01-01T00:00:00.020000Z
                        """);
    }

    @Test
    public void testAliasedColumnFollowedByWildcardInJoinQuery2() throws Exception {
        assertQuery("select x1.k col_k, * from x x1 join x x2 on x1.a = x2.a")
                .ddl("create table x as " +
                        "(" +
                        "  select" +
                        "    rnd_long() a," +
                        "    timestamp_sequence(0, 10000) k" +
                        "  from long_sequence(3)" +
                        ") timestamp(k)")
                .noRandomAccess()
                .returns("""
                        col_k\ta\tk\ta1\tk1
                        1970-01-01T00:00:00.000000Z\t4689592037643856\t1970-01-01T00:00:00.000000Z\t4689592037643856\t1970-01-01T00:00:00.000000Z
                        1970-01-01T00:00:00.010000Z\t4729996258992366\t1970-01-01T00:00:00.010000Z\t4729996258992366\t1970-01-01T00:00:00.010000Z
                        1970-01-01T00:00:00.020000Z\t7746536061816329025\t1970-01-01T00:00:00.020000Z\t7746536061816329025\t1970-01-01T00:00:00.020000Z
                        """);
    }

    @Test
    public void testAmbiguousFunction() throws Exception {
        assertQuery("select 23499000000000*10 from long_sequence(1)")
                .expectSize()
                .returns("""
                        column
                        234990000000000
                        """);
    }

    @Test
    public void testAvgDoubleColumn() throws Exception {
        final String expected = "a\tk\n";

        assertQuery("x where 1 = 0")
                .ddl("create table x as " +
                        "(" +
                        "select" +
                        " rnd_double(0)*100 a," +
                        " timestamp_sequence(0, 10000) k" +
                        " from" +
                        " long_sequence(1200000)" +
                        ") timestamp(k) partition by DAY")
                .timestamp("k")
                .expectSize()
                .returns(expected);
    }

    @Test
    public void testAvgDoubleColumnPartitionByNone() throws Exception {
        final String expected = "a\tk\n";

        assertQuery("x where 1 = 0")
                .ddl("create table x as " +
                        "(" +
                        "select" +
                        " rnd_double(0)*100 a," +
                        " timestamp_sequence(0, 10000) k" +
                        " from" +
                        " long_sequence(1200000)" +
                        ") timestamp(k)")
                .timestamp("k")
                .expectSize()
                .returns(expected);
    }

    @Test
    public void testAvgDoubleColumnWithnulls() throws Exception {
        final String expected = "a\tk\n";

        assertQuery("x where 1 = 0")
                .ddl("create table x as " +
                        "(" +
                        "select" +
                        " rnd_double(2)*100 a," +
                        " timestamp_sequence(0, 10000) k" +
                        " from" +
                        " long_sequence(1200000)" +
                        ") timestamp(k) partition by DAY")
                .timestamp("k")
                .expectSize()
                .returns(expected);
    }

    @Test
    public void testAvgDoubleEmptyColumn() throws Exception {
        final String expected = "a\tk\n";

        assertQuery("x where 1 = 0")
                .ddl("create table x as " +
                        "(" +
                        "select" +
                        " rnd_double(0)*100 a," +
                        " timestamp_sequence(0, 10000) k" +
                        " from" +
                        " long_sequence(0)" +
                        ") timestamp(k)")
                .timestamp("k")
                .expectSize()
                .returns(expected);
    }

    @Test
    public void testBindVariableInIndexedLookup() throws Exception {
        testBindVariableInIndexedLookup(true);
    }

    @Test
    public void testBindVariableInListCharBind() throws Exception {
        // pgwire binds a bpchar parameter as CHAR; a CHAR key selects the symbol spelled by that char
        for (boolean isIndexed : new boolean[]{false, true}) {
            assertMemoryLeak(() -> {
                execute("CREATE TABLE t (s SYMBOL" + (isIndexed ? " INDEX" : "") + ", v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
                execute("""
                        INSERT INTO t VALUES
                            ('A', 1, '2026-01-01T00:00:00.000000Z'),
                            ('B', 2, '2026-01-01T00:00:01.000000Z'),
                            ('C', 3, '2026-01-01T00:00:02.000000Z'),
                            ('D', 4, '2026-01-01T00:00:03.000000Z'),
                            ('A', 5, '2026-01-01T00:00:04.000000Z')
                        """);
                final String rowsABC = """
                        s\tv
                        A\t1
                        B\t2
                        C\t3
                        A\t5
                        """;
                final ObjList<BindVarTuple> inCases = new ObjList<>();
                inCases.add(BindVarTuple.ok("B,C,'A'", rowsABC, binds -> {
                    binds.setStr(0, "B");
                    binds.setStr(1, "C");
                    binds.setChar(2, 'A');
                }));
                inCases.add(BindVarTuple.ok("B,C,'C'", """
                        s\tv
                        B\t2
                        C\t3
                        """, binds -> {
                    binds.setStr(0, "B");
                    binds.setStr(1, "C");
                    binds.setChar(2, 'C');
                }));
                inCases.add(BindVarTuple.ok("B,C,'X'", """
                        s\tv
                        B\t2
                        C\t3
                        """, binds -> {
                    binds.setStr(0, "B");
                    binds.setStr(1, "C");
                    binds.setChar(2, 'X');
                }));
                assertQuery("SELECT s, v FROM t WHERE s IN ($1, $2, $3)").noLeakCheck().assertBinds(inCases);
                assertQuery("SELECT s, v FROM t WHERE s IN ($1, $2, $3) AND v > 0").noLeakCheck().assertBinds(inCases);

                final ObjList<BindVarTuple> notInCases = new ObjList<>();
                notInCases.add(BindVarTuple.ok("B,C,'A'", """
                        s\tv
                        D\t4
                        """, binds -> {
                    binds.setStr(0, "B");
                    binds.setStr(1, "C");
                    binds.setChar(2, 'A');
                }));
                assertQuery("SELECT s, v FROM t WHERE s NOT IN ($1, $2, $3)").noLeakCheck().assertBinds(notInCases);

                final ObjList<BindVarTuple> eqCases = new ObjList<>();
                eqCases.add(BindVarTuple.ok("'A'", """
                        s\tv
                        A\t1
                        A\t5
                        """, binds -> binds.setChar(0, 'A')));
                assertQuery("SELECT s, v FROM t WHERE s = $1").noLeakCheck().assertBinds(eqCases);
                assertQuery("SELECT s, v FROM t WHERE s = $1 AND v > 0").noLeakCheck().assertBinds(eqCases);

                final ObjList<BindVarTuple> latestCases = new ObjList<>();
                latestCases.add(BindVarTuple.ok("B,'A'", """
                        s\tv
                        B\t2
                        A\t5
                        """, binds -> {
                    binds.setStr(0, "B");
                    binds.setChar(1, 'A');
                }));
                assertQuery("SELECT s, v FROM (t WHERE s IN ($1, $2) LATEST ON ts PARTITION BY s) ORDER BY v")
                        .expectSize()
                        .noLeakCheck()
                        .assertBinds(latestCases);
                execute("DROP TABLE t");
            });
        }
    }

    @Test
    public void testBindVariableInListIndexedLookup() throws Exception {
        testBindVariableInLookupList(true);
    }

    @Test
    public void testBindVariableInListIndexedLookupRepeatedValues() throws Exception {
        // IN tests membership, so a key bound more than once still selects its rows once
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (s SYMBOL INDEX, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("""
                    INSERT INTO t VALUES
                        ('A', '2026-01-01T00:00:00.000000Z'),
                        ('B', '2026-01-01T00:00:01.000000Z'),
                        ('C', '2026-01-01T00:00:02.000000Z'),
                        ('D', '2026-01-01T00:00:03.000000Z'),
                        ('E', '2026-01-01T00:00:04.000000Z')
                    """);
            final String allRows = """
                    s
                    A
                    B
                    C
                    D
                    E
                    """;
            final String rowsABCD = """
                    s
                    A
                    B
                    C
                    D
                    """;
            final String rowsABC = """
                    s
                    A
                    B
                    C
                    """;
            final String rowsAC = """
                    s
                    A
                    C
                    """;
            final String rowsE = """
                    s
                    E
                    """;
            final ObjList<BindVarTuple> cases = new ObjList<>();
            cases.add(BindVarTuple.ok("A,B,C,D,E,E,E,E", allRows, binds -> setStrBinds(binds, "A", "B", "C", "D", "E", "E", "E", "E")));
            cases.add(BindVarTuple.ok("A,B,C,D,E,X,X,X", allRows, binds -> setStrBinds(binds, "A", "B", "C", "D", "E", "X", "X", "X")));
            cases.add(BindVarTuple.ok("A,B,C,D,E,E,E,E again", allRows, binds -> setStrBinds(binds, "A", "B", "C", "D", "E", "E", "E", "E")));
            cases.add(BindVarTuple.ok("E,E,E,E,E,E,E,E", rowsE, binds -> setStrBinds(binds, "E", "E", "E", "E", "E", "E", "E", "E")));
            cases.add(BindVarTuple.ok("A,A,A,B,B,B,C,C", rowsABC, binds -> setStrBinds(binds, "A", "A", "A", "B", "B", "B", "C", "C")));
            cases.add(BindVarTuple.ok("C,A,C,A,C,A,C,A", rowsAC, binds -> setStrBinds(binds, "C", "A", "C", "A", "C", "A", "C", "A")));
            // keys sort descending, so the pair A,A ends the sorted list
            cases.add(BindVarTuple.ok("A,A,B,B,C,C,D,D", rowsABCD, binds -> setStrBinds(binds, "A", "A", "B", "B", "C", "C", "D", "D")));
            assertQuery("SELECT s FROM t WHERE s IN ($1,$2,$3,$4,$5,$6,$7,$8)")
                    .noLeakCheck()
                    .assertBinds(cases);
        });
    }

    @Test
    public void testBindVariableInListLiteralSpelledAsBindVariable() throws Exception {
        // the literal '$1' and the bind variable $1 are different keys, even when one IN list holds both
        for (boolean isIndexed : new boolean[]{false, true}) {
            assertMemoryLeak(() -> {
                execute("CREATE TABLE t (s SYMBOL" + (isIndexed ? " INDEX" : "") + ", v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
                execute("""
                        INSERT INTO t VALUES
                            ('$1', 1, '2026-01-01T00:00:00.000000Z'),
                            ('B', 2, '2026-01-01T00:00:01.000000Z'),
                            ('C', 3, '2026-01-01T00:00:02.000000Z'),
                            (':b', 4, '2026-01-01T00:00:03.000000Z'),
                            ('$1', 5, '2026-01-01T00:00:04.000000Z'),
                            ('B', 6, '2026-01-01T00:00:05.000000Z'),
                            (NULL, 7, '2026-01-01T00:00:06.000000Z')
                        """);
                final String literalAndBind = """
                        s\tv
                        $1\t1
                        B\t2
                        $1\t5
                        B\t6
                        """;
                final String literalOnly = """
                        s\tv
                        $1\t1
                        $1\t5
                        """;
                final ObjList<BindVarTuple> cases = new ObjList<>();
                cases.add(BindVarTuple.ok("B", literalAndBind, binds -> binds.setStr(0, "B")));
                cases.add(BindVarTuple.ok("$1", literalOnly, binds -> binds.setStr(0, "$1")));
                assertQuery("SELECT s, v FROM t WHERE s IN ('$1', $1)").noLeakCheck().assertBinds(cases);
                assertQuery("SELECT s, v FROM t WHERE s IN ($1, '$1')").noLeakCheck().assertBinds(cases);
                assertQuery("SELECT s, v FROM t WHERE s IN ('$' || '1', $1)").noLeakCheck().assertBinds(cases);
                // the repeated $1 merges before '$1' clashes with it
                assertQuery("SELECT s, v FROM t WHERE s IN ($1, $1, '$1')").noLeakCheck().assertBinds(cases);
                final ObjList<BindVarTuple> nullCases = new ObjList<>();
                nullCases.add(BindVarTuple.ok("B", """
                        s\tv
                        $1\t1
                        B\t2
                        $1\t5
                        B\t6
                        \t7
                        """, binds -> binds.setStr(0, "B")));
                nullCases.add(BindVarTuple.ok("$1", """
                        s\tv
                        $1\t1
                        $1\t5
                        \t7
                        """, binds -> binds.setStr(0, "$1")));
                assertQuery("SELECT s, v FROM t WHERE s IN (NULL, nullif('a', 'a'), '$1', $1)")
                        .noLeakCheck()
                        .assertBinds(nullCases);

                final ObjList<BindVarTuple> notInCases = new ObjList<>();
                notInCases.add(BindVarTuple.ok("B", """
                        s\tv
                        C\t3
                        :b\t4
                        """, binds -> binds.setStr(0, "B")));
                notInCases.add(BindVarTuple.ok("$1", """
                        s\tv
                        B\t2
                        C\t3
                        :b\t4
                        B\t6
                        """, binds -> binds.setStr(0, "$1")));
                assertQuery("SELECT s, v FROM t WHERE s NOT IN ('$1', $1, NULL)").noLeakCheck().assertBinds(notInCases);
                assertQuery("SELECT s, v FROM t WHERE s NOT IN ($1, '$1', NULL)").noLeakCheck().assertBinds(notInCases);

                final ObjList<BindVarTuple> latestCases = new ObjList<>();
                latestCases.add(BindVarTuple.ok("B", """
                        s\tv
                        $1\t5
                        B\t6
                        """, binds -> binds.setStr(0, "B")));
                latestCases.add(BindVarTuple.ok("$1", """
                        s\tv
                        $1\t5
                        """, binds -> binds.setStr(0, "$1")));
                assertQuery("SELECT s, v FROM (t WHERE s IN ('$1', $1) LATEST ON ts PARTITION BY s) ORDER BY v")
                        .expectSize()
                        .noLeakCheck()
                        .assertBinds(latestCases);
                assertQuery("SELECT s, v FROM (t WHERE s IN ($1, '$1') LATEST ON ts PARTITION BY s) ORDER BY v")
                        .expectSize()
                        .noLeakCheck()
                        .assertBinds(latestCases);

                final ObjList<BindVarTuple> namedCases = new ObjList<>();
                namedCases.add(BindVarTuple.ok(":b = C", """
                        s\tv
                        C\t3
                        :b\t4
                        """, binds -> binds.setStr("b", "C")));
                assertQuery("SELECT s, v FROM t WHERE s IN (':b', :b)").noLeakCheck().assertBinds(namedCases);
                assertQuery("SELECT s, v FROM t WHERE s IN (:b, ':b')").noLeakCheck().assertBinds(namedCases);
                execute("DROP TABLE t");
            });
        }
    }

    @Test
    public void testBindVariableInListNonIndexedLookup() throws Exception {
        testBindVariableInLookupList(false);
    }

    @Test
    public void testBindVariableInNonIndexedLookup() throws Exception {
        testBindVariableInIndexedLookup(false);
    }

    @Test
    public void testBindVariableInSelect() throws Exception {
        assertMemoryLeak(() -> {
            bindVariableService.clear();
            bindVariableService.setLong(0, 10);

            assertQuery("select x, $1 from long_sequence(2)")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            x\t$1
                            1\t10
                            2\t10
                            """);
        });
    }

    @Test
    public void testBindVariableInSelect2() throws Exception {
        assertMemoryLeak(() -> {
            bindVariableService.clear();
            bindVariableService.setLong("y", 10);

            assertQuery("select x, :y from long_sequence(2)")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            x\t:y
                            1\t10
                            2\t10
                            """);
        });
    }

    @Test
    public void testBindVariableInSelect3() throws Exception {
        assertMemoryLeak(() -> {
            bindVariableService.clear();
            bindVariableService.setLong(0, 10);

            assertQuery("select x, $1 from long_sequence(2)")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            x\t$1
                            1\t10
                            2\t10
                            """);
        });
    }

    @Test
    public void testBindVariableInWhere() throws Exception {
        assertMemoryLeak(() -> {
            bindVariableService.clear();
            bindVariableService.setLong(0, 10);

            assertQuery("select x from long_sequence(100) where x = $1")
                    .noLeakCheck()
                    .returns("""
                            x
                            10
                            """);
        });
    }

    @Test
    public void testBindVariableTypesOnIndexedSymbol() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tn (s SYMBOL, v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("""
                    INSERT INTO tn VALUES
                        ('1', 1, '2026-01-01T00:00:00.000000Z'),
                        ('2', 2, '2026-01-01T00:00:01.000000Z'),
                        ('3', 3, '2026-01-01T00:00:02.000000Z'),
                        (NULL, 4, '2026-01-01T00:00:03.000000Z'),
                        ('1', 5, '2026-01-01T00:00:04.000000Z')
                    """);
            execute("CREATE TABLE ti AS (SELECT * FROM tn), INDEX(s) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");

            // the unindexed table filters every row, so it gives the reference result or error
            final ObjList<BindVariableTestSetter> binds = new ObjList<>();
            binds.add(b -> b.setStr(0, "1"));
            binds.add(b -> b.setStr(0, null));
            binds.add(b -> b.setVarchar(0, new Utf8String("1")));
            binds.add(b -> b.setChar(0, '1'));
            binds.add(b -> b.setBoolean(0, true));
            binds.add(b -> b.setByte(0, (byte) 1));
            binds.add(b -> b.setShort(0, (short) 1));
            binds.add(b -> b.setInt(0, 1));
            binds.add(b -> b.setInt(0, Numbers.INT_NULL));
            binds.add(b -> b.setLong(0, 1));
            binds.add(b -> b.setFloat(0, 1));
            binds.add(b -> b.setDouble(0, 1));
            binds.add(b -> b.setDate(0, 1));
            binds.add(b -> b.setTimestamp(0, 1));
            binds.add(b -> b.setIPv4(0, 1));
            binds.add(b -> b.setUuid(0, 1, 0));
            binds.add(b -> b.setLong256(0, 1, 0, 0, 0));
            final ObjList<String> predicates = new ObjList<>(
                    "s = $1",
                    "$1 = s",
                    "s != $1",
                    "s IN ($1)",
                    "s IN ($1, '2')",
                    "s NOT IN ($1)",
                    "s NOT IN ($1, '2')",
                    "s NOT IN ($1, concat('2', ''))",
                    "s NOT IN ('2') AND s = $1",
                    "s = $1 AND s NOT IN ('2')",
                    "s IN ('1', '2') AND s != $1",
                    "s != $1 AND s IN ('1', '2')",
                    "s NOT IN ('2') AND s != $1",
                    "s != $1 AND s NOT IN ('2')",
                    "s NOT IN ('2') AND s IN ($1)",
                    "s IN ($1) AND s NOT IN ('2')",
                    "s NOT IN ('2') AND s IN ($1, '1')",
                    "s IN ($1, '1') AND s NOT IN ('2')",
                    "s IN ('1', '2') AND s IN ($1)",
                    "s IN ($1) AND s IN ('1', '2')",
                    "s IN ('1', '2') AND s IN ($1, '3')",
                    "s IN ($1, '3') AND s IN ('1', '2')",
                    "s IN ('1', '2') AND s NOT IN ($1)",
                    "s NOT IN ($1) AND s IN ('1', '2')"
            );
            for (int i = 0, n = binds.size(); i < n; i++) {
                for (int j = 0, m = predicates.size(); j < m; j++) {
                    final String predicate = predicates.getQuick(j);
                    bindVariableService.clear();
                    binds.getQuick(i).assignBindVariables(bindVariableService);
                    final String expected = printSqlOrError("SELECT s, v FROM tn WHERE " + predicate);
                    bindVariableService.clear();
                    binds.getQuick(i).assignBindVariables(bindVariableService);
                    final String message = "bind #" + i + " " + ColumnType.nameOf(bindVariableService.getFunction(0).getType()) + ", " + predicate;
                    TestUtils.assertEquals(message, expected, printSqlOrError("SELECT s, v FROM ti WHERE " + predicate));
                }
            }

            // a bind without a type, as pgwire sends it, or a text bind keeps the index; other types filter
            final ObjList<String> keyPredicates = new ObjList<>("s = $1", "s IN ($1, $2)", "s != $1");
            for (int i = 0, n = keyPredicates.size(); i < n; i++) {
                final String predicate = keyPredicates.getQuick(i);
                final String sql = "SELECT s, v FROM ti WHERE " + predicate;
                bindVariableService.clear();
                assertQuery(sql)
                        .noLeakCheck()
                        .withBatchPlanContaining(i < 2 ? "Index Scan" : "Frame Scan", predicate)
                        .assertsPlanContaining("Index forward scan on: s");
                bindVariableService.setStr(0, "1");
                bindVariableService.setStr(1, "2");
                // Bound string values match >= 1/4 of the 5 sampled rows, so BATCH selects Frame Scan over Index Scan.
                assertQuery(sql)
                        .noLeakCheck()
                        .withBatchPlanContaining("Frame Scan", predicate)
                        .assertsPlanContaining("Index forward scan on: s");
            }
            // an integer bind keys the index by its decimal text, the text = compares the symbol with
            bindVariableService.clear();
            bindVariableService.setInt(0, 1);
            assertQuery("SELECT s, v FROM ti WHERE s = $1")
                    .noLeakCheck()
                    .withBatchPlan("""
                            -------------------------------------
                            | Id | Operation  | Table | Workers |
                            -------------------------------------
                            |* 0 | Frame Scan | ti    |       1 |
                            -------------------------------------
                            
                              0 - filter: s = $1
                                  selectivity: at least 2 of 5 sampled rows, threshold 1/4
                            """)
                    .assertsPlanContaining("filter: s=$0::int::string");
            assertQuery("SELECT s, v FROM ti WHERE s != $1")
                    .noLeakCheck()
                    .withBatchPlan("""
                            -------------------------------------
                            | Id | Operation  | Table | Workers |
                            -------------------------------------
                            |* 0 | Frame Scan | ti    |       1 |
                            -------------------------------------
                            
                              0 - filter: s != $1
                                  selectivity: at least 1 of 5 sampled rows, threshold 1/20
                            """)
                    .assertsPlanContaining("symbolFilter: s not in [$0::int::string]");
            for (String table : new String[]{"tn", "ti"}) {
                assertExceptionNoLeakCheck("SELECT s, v FROM " + table + " WHERE s = $0", 30, "invalid bind variable index [value=0]");
                assertExceptionNoLeakCheck("SELECT s, v FROM " + table + " WHERE s = $99999999999", 30, "invalid bind variable index [value=$99999999999]");
            }

            final String rowsOf1 = """
                    s\tv
                    1\t1
                    1\t5
                    """;
            final ObjList<BindVarTuple> intCases = new ObjList<>();
            intCases.add(BindVarTuple.ok("1", rowsOf1, b -> b.setInt(0, 1)));
            assertQuery("SELECT s, v FROM ti WHERE s = $1").noLeakCheck().assertBinds(intCases);
            final ObjList<BindVarTuple> namedCases = new ObjList<>();
            namedCases.add(BindVarTuple.ok(":b = 1", rowsOf1, b -> b.setInt("b", 1)));
            assertQuery("SELECT s, v FROM ti WHERE s = :b").noLeakCheck().assertBinds(namedCases);

            final ObjList<BindVarTuple> latestCases = new ObjList<>();
            latestCases.add(BindVarTuple.ok("1", """
                    s\tv
                    1\t5
                    """, b -> b.setInt(0, 1)));
            for (String table : new String[]{"tn", "ti"}) {
                // the integer bind keys the LATEST ON read as a text bind does, whose cursor reports no size
                assertQuery("SELECT s, v FROM (" + table + " WHERE s = $1 LATEST ON ts PARTITION BY s) ORDER BY v")
                        .noLeakCheck()
                        .assertBinds(latestCases);
                bindVariableService.clear();
                bindVariableService.setInt(0, 1);
                assertExceptionNoLeakCheck("SELECT s, v FROM " + table + " WHERE s IN ($1, '2') LATEST ON ts PARTITION BY s", 32, "STRING constant expected");
                bindVariableService.clear();
                bindVariableService.setDouble(0, 1);
                assertExceptionNoLeakCheck("SELECT s, v FROM " + table + " WHERE s = $1 LATEST ON ts PARTITION BY s", 28, "no matching operator `=` with the argument types: SYMBOL = DOUBLE");
            }
        });
    }

    @Test
    public void testBindVariableWithILike() throws Exception {
        testBindVariableWithLike0("ilike");
    }

    @Test
    public void testBindVariableWithLike() throws Exception {
        testBindVariableWithLike0("like");
    }

    @Test
    public void testBug484() throws Exception {
        final String sql = "select * from x2 where sym in (select distinct sym from x2 where sym in (select distinct sym from x2 where sym = 'cc')) and test_match()";
        final String expected = """
                sym
                cc
                cc
                cc
                cc
                cc
                cc
                cc
                cc
                cc
                cc
                cc
                cc
                cc
                cc
                cc
                """;
        assertMemoryLeak(() -> {
            assertQuery(sql)
                    .ddl("create table x2 as (select rnd_symbol('aa','bb','cc') sym from long_sequence(50))")
                    .returns(expected);
            assertMatchCalls(sql, null, expected);
        });
    }

    @Test
    public void testCastAndAliasedColumnAfterWildcard() throws Exception {
        assertQuery("select *, cast(k as long) klong from x")
                .ddl("create table x as " +
                        "(" +
                        "  select" +
                        "    rnd_double(0)*100 a," +
                        "    timestamp_sequence(0, 10000) k" +
                        "  from long_sequence(3)" +
                        ") timestamp(k)")
                .timestamp("k")
                .expectSize()
                .returns("""
                        a\tk\tklong
                        80.43224099968394\t1970-01-01T00:00:00.000000Z\t0
                        8.486964232560668\t1970-01-01T00:00:00.010000Z\t10000
                        8.43832076262595\t1970-01-01T00:00:00.020000Z\t20000
                        """);
    }

    @Test
    public void testCastAndAliasedColumnFollowedByWildcard() throws Exception {
        assertQuery("select cast(k as long) klong, * from x")
                .ddl("create table x as " +
                        "(" +
                        "  select" +
                        "    rnd_double(0)*100 a," +
                        "    timestamp_sequence(0, 10000) k" +
                        "  from long_sequence(3)" +
                        ") timestamp(k)")
                .timestamp("k")
                .expectSize()
                .returns("""
                        klong\ta\tk
                        0\t80.43224099968394\t1970-01-01T00:00:00.000000Z
                        10000\t8.486964232560668\t1970-01-01T00:00:00.010000Z
                        20000\t8.43832076262595\t1970-01-01T00:00:00.020000Z
                        """);
    }

    @Test
    public void testCastAndAliasedColumnFollowedByWildcardInJoinQuery() throws Exception {
        assertQuery("select cast(x1.k as long) klong1, cast(x2.k as long) klong2, * from x x1 join x x2 on x1.a = x2.a")
                .ddl("create table x as " +
                        "(" +
                        "  select" +
                        "    rnd_long() a," +
                        "    timestamp_sequence(0, 10000) k" +
                        "  from long_sequence(3)" +
                        ") timestamp(k)")
                .noRandomAccess()
                .returns("""
                        klong1\tklong2\ta\tk\ta1\tk1
                        0\t0\t4689592037643856\t1970-01-01T00:00:00.000000Z\t4689592037643856\t1970-01-01T00:00:00.000000Z
                        10000\t10000\t4729996258992366\t1970-01-01T00:00:00.010000Z\t4729996258992366\t1970-01-01T00:00:00.010000Z
                        20000\t20000\t7746536061816329025\t1970-01-01T00:00:00.020000Z\t7746536061816329025\t1970-01-01T00:00:00.020000Z
                        """);
    }

    @Test
    public void testCastAndAliasedColumnRepeatedTwiceFollowedByWildcard() throws Exception {
        assertQuery("select cast(k as long) klong, cast(k as date) kdate, * from x")
                .ddl("create table x as " +
                        "(" +
                        "  select" +
                        "    rnd_double(0)*100 a," +
                        "    timestamp_sequence(0, 10000) k" +
                        "  from long_sequence(3)" +
                        ") timestamp(k)")
                .timestamp("k")
                .expectSize()
                .returns("""
                        klong\tkdate\ta\tk
                        0\t1970-01-01T00:00:00.000Z\t80.43224099968394\t1970-01-01T00:00:00.000000Z
                        10000\t1970-01-01T00:00:00.010Z\t8.486964232560668\t1970-01-01T00:00:00.010000Z
                        20000\t1970-01-01T00:00:00.020Z\t8.43832076262595\t1970-01-01T00:00:00.020000Z
                        """);
    }

    @Test
    public void testCastAtAliasPositionIllegal() throws Exception {
        String castNotAllowed = "'cast' is not allowed here";
        assertQuery("SELECT x cast(x as LONG) FROM long_sequence(1)")
                .fails(9, castNotAllowed);
        assertQuery("SELECT x AS cast(x as LONG) FROM long_sequence(1)")
                .fails(12, "SQL keywords have to be enclosed in double quotes, such as \"cast\"");
        assertQuery("SELECT (x) cast(x as LONG) FROM long_sequence(1)")
                .fails(11, castNotAllowed);
        assertQuery("SELECT ARRAY[DOUBLE] cast(x as LONG) FROM long_sequence(1)")
                .fails(21, castNotAllowed);
        assertQuery("SELECT x[1] cast(x as LONG) FROM long_sequence(1)")
                .fails(12, castNotAllowed);
        assertQuery("SELECT x + cast(x as LONG) FROM long_sequence(1)")
                .expectSize()
                .returns("column\n2\n");
    }

    @Test
    public void testCg() throws Exception {
        assertQuery("""
                SELECT
                  'Revenue' as title,
                  current_orders as current,
                  old_orders as old,
                  current_orders - old_orders as difference,
                  ((current_orders - old_orders) / current_orders) * 100.0 difference_percentage,
                  'rag' as colors
                from
                (
                    SELECT
                      cast(max('orders_1'.revenue) as float) as current_orders,
                      cast(max('orders_2'.revenue) as float) as old_orders
                    from
                      (
                        SELECT
                          timestamp as time,
                          sum(total_revenue) as revenue
                        from
                          'mdc_data'
                        WHERE
                          timestamp > timestamp_floor('d', now()) SAMPLE BY 10s
                      ) as orders_1,
                      (
                        SELECT
                          timestamp as time,
                          sum(total_revenue) as revenue
                        from
                          'mdc_data'
                        WHERE
                          timestamp < dateadd('d', -1, now())
                          and timestamp > timestamp_floor('d', dateadd('d', -1, now())) SAMPLE BY 10s
                      ) as orders_2
                  );
                """)
                .ddl("create table mdc_data as (select rnd_double() total_revenue, timestamp_sequence(dateadd('d', -1, now()),2) timestamp from long_sequence(10000)) timestamp(timestamp) partition by day")
                .noRandomAccess()
                .expectSize()
                .returns("""
                        title\tcurrent\told\tdifference\tdifference_percentage\tcolors
                        Revenue\tnull\tnull\tnull\tnull\trag
                        """);
    }

    @Test
    public void testColumnAliasCaseSensitivity() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table trades (symbol SYMBOL)");
            execute("insert into trades values ('USD'), ('EUR')");
            assertQuery("SELECT symbol AS SYMBOL FROM trades")
                    .noLeakCheck()
                    .expectSize()
                    .returns("SYMBOL\nUSD\nEUR\n");
        });
    }

    @Test
    public void testCreateTableAsSelectUsesQueryTimestamp() throws Exception {
        assertQuery("tst")
                .ddl("create table tst as (select * from (select rnd_int() a, rnd_double() b, timestamp_sequence(0, 10000000000l) t from long_sequence(100)) timestamp(t)) timestamp(t) partition by DAY")
                .timestamp("t")
                .expectSize()
                .returns("""
                        a\tb\tt
                        -1148479920\t0.8043224099968393\t1970-01-01T00:00:00.000000Z
                        -727724771\t0.08486964232560668\t1970-01-01T02:46:40.000000Z
                        1326447242\t0.0843832076262595\t1970-01-01T05:33:20.000000Z
                        -847531048\t0.6508594025855301\t1970-01-01T08:20:00.000000Z
                        -1436881714\t0.7905675319675964\t1970-01-01T11:06:40.000000Z
                        1545253512\t0.22452340856088226\t1970-01-01T13:53:20.000000Z
                        -409854405\t0.3491070363730514\t1970-01-01T16:40:00.000000Z
                        1904508147\t0.7611029514995744\t1970-01-01T19:26:40.000000Z
                        1125579207\t0.4217768841969397\t1970-01-01T22:13:20.000000Z
                        426455968\t0.0367581207471136\t1970-01-02T01:00:00.000000Z
                        -1844391305\t0.6276954028373309\t1970-01-02T03:46:40.000000Z
                        -1153445279\t0.6778564558839208\t1970-01-02T06:33:20.000000Z
                        -1125169127\t0.8756771741121929\t1970-01-02T09:20:00.000000Z
                        -1252906348\t0.8799634725391621\t1970-01-02T12:06:40.000000Z
                        -2119387831\t0.5249321062686694\t1970-01-02T14:53:20.000000Z
                        1110979454\t0.7675673070796104\t1970-01-02T17:40:00.000000Z
                        -422941535\t0.21583224269349388\t1970-01-02T20:26:40.000000Z
                        -1271909747\t0.15786635599554755\t1970-01-02T23:13:20.000000Z
                        -2132716300\t0.1911234617573182\t1970-01-03T02:00:00.000000Z
                        -27395319\t0.5793466326862211\t1970-01-03T04:46:40.000000Z
                        -483853667\t0.9687423276940171\t1970-01-03T07:33:20.000000Z
                        -1272693194\t0.6761934857077543\t1970-01-03T10:20:00.000000Z
                        -2002373666\t0.4882051101858693\t1970-01-03T13:06:40.000000Z
                        410717394\t0.42281342727402726\t1970-01-03T15:53:20.000000Z
                        -1418341054\t0.810161274171258\t1970-01-03T18:40:00.000000Z
                        -530317703\t0.5298405941762054\t1970-01-03T21:26:40.000000Z
                        936627841\t0.022965637512889825\t1970-01-04T00:13:20.000000Z
                        -1870444467\t0.7763904674818695\t1970-01-04T03:00:00.000000Z
                        1637847416\t0.975019885372507\t1970-01-04T05:46:40.000000Z
                        -1533414895\t0.0011075361080621349\t1970-01-04T08:33:20.000000Z
                        -1515787781\t0.7643643144642823\t1970-01-04T11:20:00.000000Z
                        1920890138\t0.8001121139739173\t1970-01-04T14:06:40.000000Z
                        -1538602195\t0.18769708157331322\t1970-01-04T16:53:20.000000Z
                        -235358133\t0.16381374773748514\t1970-01-04T19:40:00.000000Z
                        -10505757\t0.6590341607692226\t1970-01-04T22:26:40.000000Z
                        -661194722\t0.40455469747939254\t1970-01-05T01:13:20.000000Z
                        1196016669\t0.8837421918800907\t1970-01-05T04:00:00.000000Z
                        -1269042121\t0.05384400312338511\t1970-01-05T06:46:40.000000Z
                        1876812930\t0.09750574414434399\t1970-01-05T09:33:20.000000Z
                        -1424048819\t0.9644183832564398\t1970-01-05T12:20:00.000000Z
                        1234796102\t0.7588175403454873\t1970-01-05T15:06:40.000000Z
                        1775935667\t0.5778947915182423\t1970-01-05T17:53:20.000000Z
                        -916132123\t0.9269068519549879\t1970-01-05T20:40:00.000000Z
                        215354468\t0.5449155021518948\t1970-01-05T23:26:40.000000Z
                        -731466113\t0.1202416087573498\t1970-01-06T02:13:20.000000Z
                        852921272\t0.9640289041849747\t1970-01-06T05:00:00.000000Z
                        -1172180184\t0.7133910271555843\t1970-01-06T07:46:40.000000Z
                        1254404167\t0.6551335839796312\t1970-01-06T10:33:20.000000Z
                        -1768335227\t0.4971342426836798\t1970-01-06T13:20:00.000000Z
                        1060917944\t0.48558682958070665\t1970-01-06T16:06:40.000000Z
                        -876466531\t0.9047642416961028\t1970-01-06T18:53:20.000000Z
                        1864113037\t0.03167026265669903\t1970-01-06T21:40:00.000000Z
                        838743782\t0.14830552335848957\t1970-01-07T00:26:40.000000Z
                        844704299\t0.9441658975532605\t1970-01-07T03:13:20.000000Z
                        -2043803188\t0.3456897991538844\t1970-01-07T06:00:00.000000Z
                        1335037859\t0.24008362859107102\t1970-01-07T08:46:40.000000Z
                        -2088317486\t0.619291960382302\t1970-01-07T11:33:20.000000Z
                        1743740444\t0.17833722747266334\t1970-01-07T14:20:00.000000Z
                        614536941\t0.2185865835029681\t1970-01-07T17:06:40.000000Z
                        -942999384\t0.3901731258748704\t1970-01-07T19:53:20.000000Z
                        -283321892\t0.7056586460237274\t1970-01-07T22:40:00.000000Z
                        502711083\t0.8438459563914771\t1970-01-08T01:26:40.000000Z
                        -636975106\t0.13006100084163252\t1970-01-08T04:13:20.000000Z
                        359345889\t0.3679848625908545\t1970-01-08T07:00:00.000000Z
                        1362833895\t0.06944480046327317\t1970-01-08T09:46:40.000000Z
                        1503763988\t0.4295631643526773\t1970-01-08T12:33:20.000000Z
                        1751526583\t0.5893398488053903\t1970-01-08T15:20:00.000000Z
                        -246923735\t0.5699444693578853\t1970-01-08T18:06:40.000000Z
                        -1311366306\t0.9918093114862231\t1970-01-08T20:53:20.000000Z
                        -1270731285\t0.32424562653969957\t1970-01-08T23:40:00.000000Z
                        387510473\t0.8998921791869131\t1970-01-09T02:26:40.000000Z
                        1677463366\t0.7458169804091256\t1970-01-09T05:13:20.000000Z
                        133913299\t0.33746104579374825\t1970-01-09T08:00:00.000000Z
                        -230430837\t0.18740488620384377\t1970-01-09T10:46:40.000000Z
                        2076507991\t0.10527282622013212\t1970-01-09T13:33:20.000000Z
                        -1613687261\t0.8291193369353376\t1970-01-09T16:20:00.000000Z
                        422714199\t0.32673950830571696\t1970-01-09T19:06:40.000000Z
                        -1121895896\t0.5992548493051852\t1970-01-09T21:53:20.000000Z
                        1295866259\t0.6455967424250787\t1970-01-10T00:40:00.000000Z
                        -1204245663\t0.6202777455654276\t1970-01-10T03:26:40.000000Z
                        -2108151088\t0.029080850168636263\t1970-01-10T06:13:20.000000Z
                        239305284\t0.10459352312331183\t1970-01-10T09:00:00.000000Z
                        82099057\t0.5346019596733254\t1970-01-10T11:46:40.000000Z
                        1728220848\t0.9418719455092096\t1970-01-10T14:33:20.000000Z
                        -623471113\t0.6341292894843615\t1970-01-10T17:20:00.000000Z
                        -907794648\t0.7340656260730631\t1970-01-10T20:06:40.000000Z
                        -292438036\t0.5025890936351257\t1970-01-10T22:53:20.000000Z
                        -1960168360\t0.8952510116133903\t1970-01-11T01:40:00.000000Z
                        -370796356\t0.48964139862697853\t1970-01-11T04:26:40.000000Z
                        -1871994006\t0.7700798090070919\t1970-01-11T07:13:20.000000Z
                        -147343840\t0.4416432347777828\t1970-01-11T10:00:00.000000Z
                        -1810676855\t0.05158459929273784\t1970-01-11T12:46:40.000000Z
                        1920398380\t0.2445295612285482\t1970-01-11T15:33:20.000000Z
                        -1465751763\t0.5466900921405317\t1970-01-11T18:20:00.000000Z
                        719189074\t0.5290006415737116\t1970-01-11T21:06:40.000000Z
                        -120660220\t0.7260468106076399\t1970-01-11T23:53:20.000000Z
                        -1234141625\t0.7229359906306887\t1970-01-12T02:40:00.000000Z
                        -720881601\t0.4592067757817594\t1970-01-12T05:26:40.000000Z
                        1826239903\t0.5716129058692643\t1970-01-12T08:13:20.000000Z
                        -1165635863\t0.05094182589333662\t1970-01-12T11:00:00.000000Z
                        """);
    }

    @Test
    public void testCreateTableIfNotExists() throws Exception {
        assertMemoryLeak(() -> {
            for (int i = 0; i < 10; i++) {
                execute("create table if not exists y as (select rnd_int() a from long_sequence(21))");
            }
        });

        assertQuery("y")
                .expectSize()
                .returns("""
                        a
                        -1148479920
                        315515118
                        1548800833
                        -727724771
                        73575701
                        -948263339
                        1326447242
                        592859671
                        1868723706
                        -847531048
                        -1191262516
                        -2041844972
                        -1436881714
                        -1575378703
                        806715481
                        1545253512
                        1569490116
                        1573662097
                        -409854405
                        339631474
                        1530831067
                        """);
    }

    @Test
    public void testCreateTableSymbolColumnViaCastCached() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table x (col string)");

            engine.clear();

            CairoConfiguration configuration = new DefaultTestCairoConfiguration(root) {
                @Override
                public boolean getDefaultSymbolCacheFlag() {
                    return false;
                }
            };

            try (
                    CairoEngine engine = new CairoEngine(configuration);
                    SqlCompiler compiler = engine.getSqlCompiler();
                    SqlExecutionContext sqlExecutionContext = TestUtils.createSqlExecutionCtx(engine)
            ) {
                execute(compiler, "create table y as (x), cast(col as symbol cache)", sqlExecutionContext);

                try (TableReader reader = engine.getReader("y")) {
                    Assert.assertTrue(reader.getSymbolMapReader(0).isCached());
                }
            }
        });
    }

    @Test
    public void testCreateTableSymbolColumnViaCastCachedSymbolCapacityHigh() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table x (col string)");

            try {
                assertExceptionNoLeakCheck("create table y as (x), cast(col as symbol capacity 100000000)");
            } catch (SqlException e) {
                Assert.assertEquals(51, e.getPosition());
                TestUtils.assertContains(e.getFlyweightMessage(), "max cached symbol capacity");
            } finally {
                engine.clear();
            }
        });
    }

    @Test
    public void testCreateTableSymbolColumnViaCastNocache() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table x (col string)");
            execute("create table y as (x), cast(col as symbol nocache)");

            try (TableReader reader = getReader("y")) {
                Assert.assertFalse(reader.getSymbolMapReader(0).isCached());
            }
        });
    }

    @Test
    public void testCteWithDoubleParensAndTimestampClauseSampleBy() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE trades (timestamp TIMESTAMP, amount DOUBLE) TIMESTAMP(timestamp) PARTITION BY DAY");
            execute("""
                    INSERT INTO trades VALUES
                        ('2024-03-08T00:00:00.000000Z', 1.0),
                        ('2024-03-08T12:00:00.000000Z', 2.0),
                        ('2024-03-08T23:30:00.000000Z', 4.0),
                        ('2024-03-09T00:00:00.000000Z', 100.0),
                        ('2024-03-10T07:00:00.000000Z', 200.0),
                        ('2024-03-10T08:00:00.000000Z', 8.0),
                        ('2024-03-11T10:00:00.000000Z', 16.0),
                        ('2024-03-11T23:00:00.000000Z', 32.0),
                        ('2024-03-12T01:00:00.000000Z', 400.0)""");
            assertQuery("""
                    WITH Test AS ((
                     SELECT timestamp AS ts, amount
                    FROM (
                     SELECT timestamp, amount
                     FROM trades
                     WHERE timestamp IN '2024-03-08'\s
                     OR timestamp BETWEEN('2024-03-10T08:00:00Z', '2024-03-12')
                    ) timestamp(timestamp))
                    ) SELECT ts, sum(amount) FROM Test \
                    SAMPLE BY 1d ALIGN TO CALENDAR TIME ZONE 'America/New_York'""")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .returns("""
                            ts\tsum
                            2024-03-07T05:00:00.000000Z\t1.0
                            2024-03-08T05:00:00.000000Z\t6.0
                            2024-03-10T05:00:00.000000Z\t8.0
                            2024-03-11T04:00:00.000000Z\t48.0
                            """);
        });
    }

    @Test
    public void testCursorForLatestByOnSubQueryOutputNotOrderedByTimestamp() throws Exception {
        // LatestByLightRecordCursorFactory does NOT emit rows in designated-timestamp order. The cursor
        // iterates its latest-by map in partition-key INSERTION order -- the order each key first
        // appears in the ascending base scan -- while the row it emits for a key carries that key's MAX
        // timestamp. Those two orderings are unrelated, so the factory advertises no designated
        // timestamp.
        //
        // Reaching that factory takes a sub-query SqlOptimiser.pushLatestByToTableModel refuses to
        // hoist. The sub-query below projects a subset of the table's columns, which fails the
        // full-identity-projection test, so LATEST ON really does read a derived cursor. Scanning x
        // ascending by k, the keys first appear in the order CC (day 1), BB (day 2), so the map emits
        // CC then BB. But CC's latest k is day 4 and BB's latest k is day 3, so the emitted timestamps
        // come out DESCENDING. Adding ORDER BY k re-sorts the very same two rows into ascending order,
        // proving the raw output was not timestamp-sorted to begin with.
        assertMemoryLeak(() -> {
            execute("create table x (a double, b symbol, k timestamp) timestamp(k) partition by DAY");
            execute(
                    """
                            insert into x values
                            (10.0, 'CC', '1970-01-01T00:00:00.000000Z'),
                            (20.0, 'BB', '1970-01-02T00:00:00.000000Z'),
                            (30.0, 'BB', '1970-01-03T00:00:00.000000Z'),
                            (40.0, 'CC', '1970-01-04T00:00:00.000000Z')"""
            );

            // Raw latest-by output, no ORDER BY: map order is CC, BB and their latest k descends.
            // The unordered output advertises no designated timestamp -- returns() without timestamp()
            // asserts exactly that (timestampIndex == -1).
            assertQuery("(select b, k from x where b in ('BB','CC') and a > 0) latest on k partition by b")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            b\tk
                            CC\t1970-01-04T00:00:00.000000Z
                            BB\t1970-01-03T00:00:00.000000Z
                            """);

            // The same two rows, this time actually sorted: ORDER BY k yields ascending timestamps.
            assertQuery("(select b, k from x where b in ('BB','CC') and a > 0) latest on k partition by b order by k")
                    .noLeakCheck()
                    .timestamp("k")
                    .expectSize()
                    .returns("""
                            b\tk
                            BB\t1970-01-03T00:00:00.000000Z
                            CC\t1970-01-04T00:00:00.000000Z
                            """);

            // An identity projection also keeps map order: an ordinary sub-query must not use the
            // scalar-expiry-only hoist, even when the filters span both query levels.
            assertQuery("(x where b in ('BB','CC')) where a > 0 latest on k partition by b")
                    .noLeakCheck()
                    .expectSize()
                    .withPlanContaining("LatestBy light")
                    .withBatchPlan("""
                            ---------------------------------------
                            | Id | Operation    | Table | Workers |
                            ---------------------------------------
                            |  0 | Latest By    |       |       1 |
                            |* 1 | └─Table Scan | x     |       1 |
                            ---------------------------------------
                            
                              0 - keys: [b]
                                  timestamp: k
                              1 - filter: b IN ('BB', 'CC') AND a > 0
                            """)
                    .returns("""
                            a\tb\tk
                            40.0\tCC\t1970-01-04T00:00:00.000000Z
                            30.0\tBB\t1970-01-03T00:00:00.000000Z
                            """);

            // The direct-table path keeps its designated timestamp and emits the same winners in
            // timestamp order. Ordinary sub-queries no longer use the scalar-expiry-only hoist.
            assertQuery("x where b in ('BB','CC') and a > 0 latest on k partition by b")
                    .noLeakCheck()
                    .timestamp("k")
                    .expectSize()
                    .returns("""
                            a\tb\tk
                            30.0\tBB\t1970-01-03T00:00:00.000000Z
                            40.0\tCC\t1970-01-04T00:00:00.000000Z
                            """);
        });
    }

    @Test
    public void testCursorForLatestByOnSubQueryWithRandomAccessSupport() throws Exception {
        // Ordinary sub-queries keep LatestBy light, which emits in partition-key (map) order and
        // advertises no designated timestamp, even when these particular winners happen to ascend.
        assertQuery("(x where b in ('BB','CC')) where a > 0 latest on k partition by b")
                .ddl("create table x as " +
                        "(" +
                        "select" +
                        " rnd_double(0)*100 a," +
                        " rnd_symbol('AA','BB','CC') b," +
                        " timestamp_sequence(0, 100000000000) k" +
                        " from long_sequence(20)" +
                        ") timestamp(k) partition by DAY")
                .expectSize()
                .withPlanContaining("LatestBy light")
                .withBatchPlan("""
                        ---------------------------------------
                        | Id | Operation    | Table | Workers |
                        ---------------------------------------
                        |  0 | Latest By    |       |       1 |
                        |* 1 | └─Table Scan | x     |       1 |
                        ---------------------------------------
                        
                          0 - keys: [b]
                              timestamp: k
                          1 - filter: b IN ('BB', 'CC') AND a > 0
                        """)
                .returns("""
                        a\tb\tk
                        81.0161274171258\tCC\t1970-01-21T20:00:00.000000Z
                        37.62501709498378\tBB\t1970-01-22T23:46:40.000000Z
                        """);
    }

    @Test
    public void testCursorForLatestByOnSubQueryWithoutRandomAccessSupport() throws Exception {
        assertQuery("(select b, max(k) k from x where b in ('BB','CC') sample by 1T ALIGN TO FIRST OBSERVATION) latest on k partition by b")
                .ddl("create table x as " +
                        "(" +
                        "select" +
                        " rnd_double(0)*100 a," +
                        " rnd_symbol('AA','BB','CC') b," +
                        " timestamp_sequence(0, 100000000000) k" +
                        " from long_sequence(20)" +
                        ") timestamp(k) partition by DAY")
                .noRandomAccess()
                .expectSize()
                .returns("""
                        b\tk
                        CC\t1970-01-21T20:00:00.000000Z
                        BB\t1970-01-22T23:46:40.000000Z
                        """);
    }

    @Test
    public void testDistinctFunctionColumn() throws Exception {
        final String expected = """
                v
                0.0
                1.0
                2.0
                3.0
                4.0
                5.0
                6.0
                7.0
                8.0
                9.0
                10.0
                """;

        assertQuery("select distinct round(val*10, 0) v from prices order by 1")
                .ddl("""
                        create table prices as \
                        (\
                         SELECT\s
                         rnd_double(0) val
                         from\
                         long_sequence(1200000)\
                        )""")
                .expectSize()
                .returns(expected);
    }

    @Test
    public void testDistinctOperatorColumn() throws Exception {
        final String expected = """
                v
                2.0
                3.0
                4.0
                5.0
                6.0
                7.0
                8.0
                9.0
                10.0
                11.0
                12.0
                """;

        assertQuery("select distinct 2+round(val*10,0) v from prices order by 1")
                .ddl("""
                        create table prices as \
                        (\
                         SELECT\s
                         rnd_double(0) val
                         from\
                         long_sequence(1200000)\
                        )""")
                .expectSize()
                .returns(expected);
    }

    @Test
    public void testDistinctSymbolColumn() throws Exception {
        final String expected = """
                pair
                A
                B
                C
                """;

        assertQuery("select distinct pair from prices order by pair")
                .ddl("""
                        create table prices as \
                        (\
                         SELECT\s
                         x ID, --increasing integer
                         rnd_symbol('A', 'B', 'C') pair,\s
                         rnd_double(0) length,
                         rnd_double(0) height\
                         from\
                         long_sequence(1200000)\
                        )""")
                .expectSize()
                .returns(expected);
    }

    @Test
    public void testDistinctSymbolColumnWithFilter() throws Exception {
        final String expected = """
                pair
                A
                B
                """;

        assertQuery("select distinct pair from prices where pair in ('A','B') order by 1")
                .ddl("""
                        create table prices as \
                        (\
                         SELECT\s
                         x ID, --increasing integer
                         rnd_symbol('A', 'B', 'C') pair,\s
                         rnd_double(0) length,
                         rnd_double(0) height\
                         from\
                         long_sequence(1200000)\
                        )""")
                .expectSize()
                .returns(expected);
    }

    @Test
    public void testDoesntFailForOrderByPositionWithColumnAliasesAndInvalidAggregateFuncCall() throws Exception {
        // This query was leading to an NPE in the past.
        assertQuery("select b col_1, count(a) col_cnt from x order by 2 desc, 1 asc")
                .ddl("create table x as " +
                        "(" +
                        "select" +
                        " rnd_double(0)*100 a," +
                        " rnd_symbol(5,4,4,1) b," +
                        " timestamp_sequence(0, 100000000000) k" +
                        " from" +
                        " long_sequence(20)" +
                        ") timestamp(k) partition by DAY")
                .expectSize()
                .returns("""
                        col_1\tcol_cnt
                        \t11
                        PEHN\t4
                        HYRX\t2
                        VTJW\t2
                        RXGZ\t1
                        """);
    }

    @Test
    public void testDynamicTimestamp() throws Exception {
        TestMatchFunctionFactory.clear();
        // no index
        final String expected = """
                a\tb\tk
                21.583224269349387\tYSBE\t1970-01-07T22:40:00.000000Z
                """;

        assertQuery("select * from (x timestamp(k)) where k IN '1970-01-07'")
                .ddl("create table x as " +
                        "(" +
                        "select" +
                        " rnd_double(0)*100 a," +
                        " rnd_str(4,4,1) b," +
                        " timestamp_sequence(0, 100000000000) k" +
                        " from" +
                        " long_sequence(20)" +
                        ")")
                .timestamp("k")
                .returns(expected);
    }

    @Test
    public void testEqGeoHashWhenOtherIsStr1() throws Exception {
        assertMemoryLeak(() -> {
            createGeoHashTable(4);
            assertQuery("select * from pos where hash = 'ewef'")
                    .timestamp("time")
                    .sizeMayVary()
                    .noLeakCheck()
                    .returns("""
                            time\tuuid\thash
                            2021-05-10T23:59:59.439000Z\tbbb\tewef
                            """);
        });
    }

    @Test
    public void testEqGeoHashWhenOtherIsStr2() throws Exception {
        assertMemoryLeak(() -> {
            createGeoHashTable(4);
            assertQuery("select * from pos where 'ewef' = hash")
                    .timestamp("time")
                    .sizeMayVary()
                    .noLeakCheck()
                    .returns("""
                            time\tuuid\thash
                            2021-05-10T23:59:59.439000Z\tbbb\tewef
                            """);
        });
    }

    @Test
    public void testFailsForLatestByOnSubQueryWithNoTimestampSpecified() throws Exception {
        assertQuery("with tab as (x where b in ('BB')) select * from tab latest by b")
                .ddl("create table x as " +
                        "(" +
                        "select" +
                        " rnd_symbol('AA','BB','CC') b," +
                        " timestamp_sequence(0, 100000000000) k" +
                        " from long_sequence(20)" +
                        ")")
                .fails(34, "latest by query does not provide dedicated TIMESTAMP column");
    }

    @Test
    public void testFilterAPI() throws Exception {
        final String sql = "select * from x where test_match()";
        // no index
        final String expected = """
                a\tb\tk
                80.43224099968394\tCPSW\t1970-01-01T00:00:00.000000Z
                93.4460485739401\tPEHN\t1970-01-02T03:46:40.000000Z
                88.99286912289664\tSXUX\t1970-01-03T07:33:20.000000Z
                42.17768841969397\tGPGW\t1970-01-04T11:20:00.000000Z
                66.93837147631712\tDEYY\t1970-01-05T15:06:40.000000Z
                0.35983672154330515\tHFOW\t1970-01-06T18:53:20.000000Z
                21.583224269349387\tYSBE\t1970-01-07T22:40:00.000000Z
                12.503042190293423\tSHRU\t1970-01-09T02:26:40.000000Z
                67.00476391801053\tQULO\t1970-01-10T06:13:20.000000Z
                81.0161274171258\tTJRS\t1970-01-11T10:00:00.000000Z
                24.59345277606021\tRFBV\t1970-01-12T13:46:40.000000Z
                49.00510449885239\tOOZZ\t1970-01-13T17:33:20.000000Z
                18.769708157331323\tMYIC\t1970-01-14T21:20:00.000000Z
                22.82233596526786\tUICW\t1970-01-16T01:06:40.000000Z
                88.2822836669774\t\t1970-01-17T04:53:20.000000Z
                45.659895188239794\tDOTS\t1970-01-18T08:40:00.000000Z
                97.03060808244088\tCTGQ\t1970-01-19T12:26:40.000000Z
                12.02416087573498\tWCKY\t1970-01-20T16:13:20.000000Z
                63.59144993891355\tDSWU\t1970-01-21T20:00:00.000000Z
                50.65228336156442\tLNVT\t1970-01-22T23:46:40.000000Z
                """;
        assertMemoryLeak(() -> {
            assertQuery(sql)
                    .ddl("create table x as " +
                            "(" +
                            "select" +
                            " rnd_double(0)*100 a," +
                            " rnd_str(4,4,1) b," +
                            " timestamp_sequence(0, 100000000000) k" +
                            " from" +
                            " long_sequence(20)" +
                            ") timestamp(k) partition by DAY")
                    .timestamp("k")
                    .noLeakCheck()
                    .returns(expected);
            assertMatchCalls(sql, "k", expected);
        });
    }

    @Test
    public void testFilterConstantTrue() throws Exception {
        Record[] expected = new Record[]{
                new Record() {
                    @Override
                    public double getDouble(int col) {
                        return 551.3822454600646;
                    }
                }
        };
        assertQuery("(select sum(a) from x) where 1=1")
                .ddl("create table x as " +
                        "(" +
                        "select" +
                        " rnd_double(0)*100 a," +
                        " timestamp_sequence(0, 10000) k" +
                        " from" +
                        " long_sequence(12)" +
                        ") timestamp(k)")
                .expectSize()
                .returnsRecords(expected);
    }

    @Test
    public void testFilterFunctionOnSubQuery() throws Exception {
        TestMatchFunctionFactory.clear();
        // no index
        final String expected = """
                a\tb\tk
                93.4460485739401\tPEHN\t1970-01-02T03:46:40.000000Z
                88.2822836669774\t\t1970-01-17T04:53:20.000000Z
                """;
        assertMemoryLeak(() -> {
            assertQuery("select * from x where cast(b as symbol) in (select rnd_str('PEHN', 'HYRX', null) a from long_sequence(10)) and test_match()")
                    .noLeakCheck()
                    .ddl("create table x as " +
                            "(" +
                            "select" +
                            " rnd_double(0)*100 a," +
                            " rnd_str(4,4,1) b," +
                            " timestamp_sequence(0, 100000000000) k" +
                            " from" +
                            " long_sequence(20)" +
                            ") timestamp(k) partition by DAY")
                    .mutateWith("insert into x select * from (" +
                            "select" +
                            " 0.0992," +
                            " 'HYRX'," +
                            " to_timestamp('1971', 'yyyy') t" +
                            " from long_sequence(1)" +
                            ") timestamp(t)")
                    .timestamp("k")
                    .returns(expected, expected +
                            "0.0992\tHYRX\t1971-01-01T00:00:00.000000Z\n");
            Assert.assertTrue(TestMatchFunctionFactory.assertAPI(sqlExecutionContext));
        });
    }

    @Test
    public void testFilterNotEqualsWithIndexedBindVariableSingleIndexedSymbol() throws Exception {
        bindVariableService.clear();
        bindVariableService.setStr(0, "HYRX");
        testFilterWithSymbolBindVariableNotEquals("select * from x where b != $1", true);
    }

    @Test
    public void testFilterNotEqualsWithIndexedBindVariableSingleNonIndexedSymbolNotEquals() throws Exception {
        bindVariableService.clear();
        bindVariableService.setStr(0, "HYRX");
        testFilterWithSymbolBindVariableNotEquals("select * from x where b != $1", false);
    }

    @Test
    public void testFilterNotEqualsWithNamedBindVariableSingleIndexedSymbol() throws Exception {
        bindVariableService.clear();
        bindVariableService.setStr("b", "HYRX");
        testFilterWithSymbolBindVariableNotEquals("select * from x where b != :b", true);
    }

    @Test
    public void testFilterNotEqualsWithNamedBindVariableSingleNonIndexedSymbolNotEquals() throws Exception {
        bindVariableService.clear();
        bindVariableService.setStr("b", "HYRX");
        testFilterWithSymbolBindVariableNotEquals("select * from x where b != :b", false);
    }

    @Test
    public void testFilterOnConstantFalse() throws Exception {
        assertQuery("select * from x o where 10 < 8")
                .ddl("create table x as " +
                        "(" +
                        "select" +
                        " rnd_double(0)*100 a," +
                        " rnd_symbol(5,4,4,1) b," +
                        " timestamp_sequence(0, 1000000000) k" +
                        " from long_sequence(20)" +
                        "), index(b) timestamp(k)")
                .timestamp("k")
                .mutateWith("insert into x select * from (" +
                        "select" +
                        " rnd_double(0)*100," +
                        " rnd_symbol(5,4,4,1)," +
                        " timestamp_sequence(to_timestamp('2019', 'yyyy'), 1000000000) timestamp" +
                        " from long_sequence(50)" +
                        ") timestamp(timestamp)")
                .returns((CharSequence) null, null);
    }

    @Test
    public void testFilterOnIndexAndExpression() throws Exception {
        TestMatchFunctionFactory.clear();

        assertQuery("""
                SELECT
                    DISTINCT E.contactId AS contactId
                FROM
                    contact_events E
                WHERE
                    E.groupId = 'ZIMN'
                    AND E.eventId = 'IPHZ'
                EXCEPT
                SELECT
                    DISTINCT E.contactId AS contactId
                FROM
                    contact_events  E
                WHERE
                    E.groupId = 'MLGL'
                    AND E.site__clean = 'EPIH'""")
                .ddl("create table contact_events as (" +
                        "select" +
                        " rnd_str(5,10,0) id," +
                        " rnd_str(5,10,0) contactId," +
                        " rnd_symbol(5,4,4,1) site__query__utm_source," +
                        " rnd_symbol(5,4,4,1) site__query__utm_medium," +
                        " rnd_symbol(5,4,4,1) site__query__utm_campaign," +
                        " rnd_symbol(5,4,4,1) site__query__campaignId," +
                        " rnd_symbol(5,4,4,1) site__query__campaignGroupId," +
                        " rnd_symbol(5,4,4,1) site__query__adsetId," +
                        " rnd_symbol(5,4,4,1) site__query__adId," +
                        " rnd_symbol(5,4,4,1) site__main," +
                        " rnd_str(5,10,0) site__queryString," +
                        " rnd_str(5,10,0) site__clean," +
                        " rnd_symbol(5,4,4,1) site__hash," +
                        " rnd_symbol(5,4,4,1) eventId," +
                        " rnd_symbol(5,4,4,1) groupId" +
                        " from long_sequence(100)" +
                        ")," +
                        " index(groupId)")
                .returns("""
                        contactId
                        KOJSOLDYRO
                        SKEDJ
                        """);
    }

    @Test
    public void testFilterOnInterval() throws Exception {
        final String sql = "select * from x o where k IN '1970-01-01T03:36:40;45m' and test_match()";
        final String expected = """
                a\tb\tk
                84.45258177211063\tPEHN\t1970-01-01T03:36:40.000000Z
                97.5019885372507\t\t1970-01-01T03:53:20.000000Z
                49.00510449885239\tPEHN\t1970-01-01T04:10:00.000000Z
                """;
        assertMemoryLeak(() -> {
            assertQuery(sql)
                    .ddl("create table x as " +
                            "(" +
                            "select" +
                            " rnd_double(0)*100 a," +
                            " rnd_symbol(5,4,4,1) b," +
                            " timestamp_sequence(0, 1000000000) k" +
                            " from long_sequence(20)" +
                            "), index(b) timestamp(k)")
                    .timestamp("k")
                    .noLeakCheck()
                    .returns(expected);
            assertMatchCalls(sql, "k", expected);
        });
    }

    @Test
    public void testFilterOnIntervalAndFilter() throws Exception {
        final String sql = "select * from x o where k IN '1970-01-01T03:36:40;45m' and a > 50 and test_match()";
        final String expected = """
                a\tb\tk
                84.45258177211063\tPEHN\t1970-01-01T03:36:40.000000Z
                97.5019885372507\t\t1970-01-01T03:53:20.000000Z
                """;
        assertMemoryLeak(() -> {
            assertQuery(sql)
                    .ddl("create table x as " +
                            "(" +
                            "select" +
                            " rnd_double(0)*100 a," +
                            " rnd_symbol(5,4,4,1) b," +
                            "  timestamp_sequence(0, 1000000000) k" +
                            " from" +
                            " long_sequence(20)" +
                            "), index(b) timestamp(k)")
                    .timestamp("k")
                    .noLeakCheck()
                    .returns(expected);
            assertMatchCalls(sql, "k", expected);
        });
    }

    @Test
    public void testFilterOnIntrinsicFalse() throws Exception {
        assertQuery("select * from x o where o.b in ('HYRX','PEHN', null) and a < a")
                .ddl("create table x as (select rnd_double(0)*100 a, rnd_symbol(5,4,4,1) b, timestamp_sequence(0, 1000000000) k from long_sequence(20)), index(b)")
                .returns((CharSequence) null);
    }

    @Test
    public void testFilterOnNull() throws Exception {
        final String expected = """
                a\tb
                11.427984775756228\t
                87.99634725391621\t
                32.881769076795045\t
                57.93466326862211\t
                26.922103479744898\t
                52.98405941762054\t
                97.5019885372507\t
                80.01121139739173\t
                92.050039469858\t
                45.6344569609078\t
                40.455469747939254\t
                """;
        assertQuery("select * from x where b = null")
                .ddl("create table x as (select rnd_double(0)*100 a, rnd_symbol(5,4,4,1) b from long_sequence(20)), index(b)")
                .mutateWith("insert into x (a,b)" +
                        " select" +
                        " rnd_double(0)*100, " +
                        " rnd_symbol(5,4,4,1)" +
                        " from long_sequence(15)")
                .returns(expected, expected +
                        "54.49155021518948\t\n" +
                        "76.9238189433781\t\n" +
                        "58.912164838797885\t\n" +
                        "44.80468966861358\t\n" +
                        "89.40917126581896\t\n" +
                        "3.993124821273464\t\n");
    }

    @Test
    public void testFilterOnSubQueryAfterEquality() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE k (s SYMBOL)");
            execute("INSERT INTO k VALUES ('A'), ('B')");
            for (String index : new String[]{"", " INDEX"}) {
                execute("CREATE TABLE t (s SYMBOL" + index + ", ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
                execute("""
                        INSERT INTO t VALUES
                        ('A', '2026-01-01T00:00:00.000000Z'),
                        ('B', '2026-01-01T00:00:01.000000Z'),
                        ('C', '2026-01-01T00:00:02.000000Z'),
                        ('A', '2026-01-01T00:00:03.000000Z'),
                        ('B', '2026-01-01T00:00:04.000000Z'),
                        ('C', '2026-01-01T00:00:05.000000Z')""");
                final String rowsA = """
                        s\tts
                        A\t2026-01-01T00:00:00.000000Z
                        A\t2026-01-01T00:00:03.000000Z
                        """;
                assertQuery("SELECT * FROM t WHERE s = 'A' AND s IN (SELECT s FROM k)")
                        .noLeakCheck()
                        .timestamp("ts")
                        .returns(rowsA);
                assertQuery("SELECT * FROM t WHERE s IN (SELECT s FROM k) AND s = 'A'")
                        .noLeakCheck()
                        .timestamp("ts")
                        .returns(rowsA);
                assertQuery("SELECT * FROM t WHERE s = 'C' AND s IN (SELECT s FROM k)")
                        .noLeakCheck()
                        .timestamp("ts")
                        .returns("s\tts\n");
                assertQuery("SELECT * FROM t WHERE s = 'A' AND s IN (SELECT s FROM k WHERE s = 'B')")
                        .noLeakCheck()
                        .timestamp("ts")
                        .returns("s\tts\n");
                assertQuery("SELECT * FROM t WHERE s = 'A' AND s IN (SELECT s FROM k) AND ts > '2026-01-01T00:00:01'")
                        .noLeakCheck()
                        .timestamp("ts")
                        .returns("""
                                s\tts
                                A\t2026-01-01T00:00:03.000000Z
                                """);
                assertQuery("SELECT * FROM t WHERE s = 'A' AND s IN (SELECT s FROM k) LATEST ON ts PARTITION BY s")
                        .noLeakCheck()
                        .timestamp("ts")
                        .returns("""
                                s\tts
                                A\t2026-01-01T00:00:03.000000Z
                                """);
                execute("DROP TABLE t");
            }
        });
    }

    @Test
    public void testFilterOnSubQueryIndexed() throws Exception {
        TestMatchFunctionFactory.clear();
        final String expected = """
                a\tb\tk
                11.427984775756228\t\t1970-01-01T00:00:00.000000Z
                23.90529010846525\tRXGZ\t1970-01-03T07:33:20.000000Z
                87.99634725391621\t\t1970-01-05T15:06:40.000000Z
                32.881769076795045\t\t1970-01-06T18:53:20.000000Z
                97.71103146051203\tHYRX\t1970-01-07T22:40:00.000000Z
                57.93466326862211\t\t1970-01-10T06:13:20.000000Z
                12.026122412833129\tHYRX\t1970-01-11T10:00:00.000000Z
                26.922103479744898\t\t1970-01-13T17:33:20.000000Z
                52.98405941762054\t\t1970-01-14T21:20:00.000000Z
                97.5019885372507\t\t1970-01-17T04:53:20.000000Z
                80.01121139739173\t\t1970-01-19T12:26:40.000000Z
                92.050039469858\t\t1970-01-20T16:13:20.000000Z
                45.6344569609078\t\t1970-01-21T20:00:00.000000Z
                40.455469747939254\t\t1970-01-22T23:46:40.000000Z
                """;
        assertQuery("select * from x where b in (select list('RXGZ', 'HYRX', null, 'ABC') a from long_sequence(10)) and test_match()")
                .ddl("create table x as " +
                        "(" +
                        "select" +
                        " rnd_double(0)*100 a," +
                        " rnd_symbol(5,4,4,1) b," +
                        " timestamp_sequence(0, 100000000000) k" +
                        " from" +
                        " long_sequence(20)" +
                        "),index(b) timestamp(k) partition by DAY")
                .timestamp("k")
                .mutateWith("insert into x select * from (" +
                        "select" +
                        " rnd_double(0)*100," +
                        " 'ABC'," +
                        " to_timestamp('1971', 'yyyy') t" +
                        " from long_sequence(1)" +
                        ") timestamp(t)")
                .returns(expected, expected +
                        "56.594291398612405\tABC\t1971-01-01T00:00:00.000000Z\n");
        Assert.assertTrue(TestMatchFunctionFactory.assertAPI(sqlExecutionContext));
    }

    @Test
    public void testFilterOnSubQueryIndexedAndFiltered() throws Exception {
        TestMatchFunctionFactory.clear();
        final String expected = """
                b\tk\ta
                HYRX\t1970-01-07T22:40:00.000000Z\t97.71103146051203
                HYRX\t1970-01-11T10:00:00.000000Z\t12.026122412833129
                """;

        assertQuery("select b, k, a from x where b in (select list('RXGZ', 'HYRX', null, 'ABC') a from long_sequence(10)) and b = 'HYRX'")
                .ddl("create table x as " +
                        "(" +
                        "select" +
                        " rnd_double(0)*100 a," +
                        " rnd_symbol(5,4,4,1) b," +
                        " timestamp_sequence(0, 100000000000) k" +
                        " from" +
                        " long_sequence(20)" +
                        "),index(b) timestamp(k) partition by DAY")
                .timestamp("k")
                .mutateWith("insert into x select * from (" +
                        "select" +
                        " rnd_double(0)*100," +
                        " 'HYRX'," +
                        " to_timestamp('1971', 'yyyy') t" +
                        " from long_sequence(1)" +
                        ") timestamp(t)")
                .returns(expected, expected +
                        "HYRX\t1971-01-01T00:00:00.000000Z\t56.594291398612405\n");
    }

    @Test
    public void testFilterOnSubQueryIndexedDeferred() throws Exception {
        assertQuery("select * from x where b in (select rnd_symbol('ABC') a from long_sequence(10))")
                .ddl("create table x as " +
                        "(" +
                        "select" +
                        " rnd_double(0)*100 a," +
                        " rnd_symbol(5,4,4,1) b," +
                        " timestamp_sequence(0, 100000000000) k" +
                        " from" +
                        " long_sequence(20)" +
                        "),index(b) timestamp(k) partition by DAY")
                .timestamp("k")
                .mutateWith("insert into x select * from (" +
                        "select" +
                        " rnd_double(0)*100," +
                        " 'ABC'," +
                        " to_timestamp('1971', 'yyyy') t" +
                        " from long_sequence(5)" +
                        ") timestamp(t)")
                .returns(null, """
                        a\tb\tk
                        95.40069089049732\tABC\t1971-01-01T00:00:00.000000Z
                        25.53319339703062\tABC\t1971-01-01T00:00:00.000000Z
                        89.40917126581896\tABC\t1971-01-01T00:00:00.000000Z
                        28.799739396819312\tABC\t1971-01-01T00:00:00.000000Z
                        68.06873134626417\tABC\t1971-01-01T00:00:00.000000Z
                        """);
    }

    @Test
    public void testFilterOnSubQueryIndexedFiltered() throws Exception {
        TestMatchFunctionFactory.clear();

        final String expected = """
                a\tb\tk
                11.427984775756228\t\t1970-01-01T00:00:00.000000Z
                23.90529010846525\tRXGZ\t1970-01-03T07:33:20.000000Z
                32.881769076795045\t\t1970-01-06T18:53:20.000000Z
                57.93466326862211\t\t1970-01-10T06:13:20.000000Z
                12.026122412833129\tHYRX\t1970-01-11T10:00:00.000000Z
                26.922103479744898\t\t1970-01-13T17:33:20.000000Z
                52.98405941762054\t\t1970-01-14T21:20:00.000000Z
                45.6344569609078\t\t1970-01-21T20:00:00.000000Z
                40.455469747939254\t\t1970-01-22T23:46:40.000000Z
                """;
        assertMemoryLeak(() -> {
            assertQuery("select * from x where b in (select list('RXGZ', 'HYRX', null, 'ABC') a from long_sequence(10)) and test_match()" +
                    "and a < 80")
                    .ddl("create table x as " +
                            "(" +
                            "select" +
                            " rnd_double(0)*100 a," +
                            " rnd_symbol(5,4,4,1) b," +
                            " timestamp_sequence(0, 100000000000) k" +
                            " from" +
                            " long_sequence(20)" +
                            "),index(b) timestamp(k) partition by DAY")
                    .timestamp("k")
                    .noLeakCheck()
                    .mutateWith("insert into x select * from (" +
                            "select" +
                            " rnd_double(0)*100," +
                            " 'ABC'," +
                            " to_timestamp('1971', 'yyyy') t" +
                            " from long_sequence(5)" +
                            ") timestamp(t)")
                    .returns(expected, expected + "56.594291398612405\tABC\t1971-01-01T00:00:00.000000Z\n" +
                            "72.30015763133606\tABC\t1971-01-01T00:00:00.000000Z\n" +
                            "12.105630273556178\tABC\t1971-01-01T00:00:00.000000Z\n" +
                            "11.585982949541474\tABC\t1971-01-01T00:00:00.000000Z\n");
            // these value are also ok because ddl2 is present, there is another round of check for that
            // this ensures that "init" on filter is invoked
            Assert.assertTrue(TestMatchFunctionFactory.assertAPI(sqlExecutionContext));
        });
    }

    @Test
    public void testFilterOnSubQueryIndexedFilteredEmpty() throws Exception {
        TestMatchFunctionFactory.clear();

        final String expected = "a\tb\tk\n";
        assertMemoryLeak(() -> {
            assertQuery("select * from x where b in (select list('RXGZ', 'HYRX', null, 'ABC') a from long_sequence(10)) and test_match() and 1 = 2")
                    .ddl("create table x as " +
                            "(" +
                            "select" +
                            " rnd_double(0)*100 a," +
                            " rnd_symbol(5,4,4,1) b," +
                            " timestamp_sequence(0, 100000000000) k" +
                            " from" +
                            " long_sequence(20)" +
                            "),index(b) timestamp(k) partition by DAY")
                    .timestamp("k")
                    .expectSize()
                    .noLeakCheck()
                    .returns(expected);
            // 1 = 2 folds the conjunction at bind time without instantiating test_match()
            Assert.assertEquals(0, TestMatchFunctionFactory.getOpenCounter());
            Assert.assertEquals(0, TestMatchFunctionFactory.getCloseCount());
        });
    }

    @Test
    public void testFilterOnSubQueryIndexedStrColumn() throws Exception {
        assertQuery("select * from x where b in (select 'ABC' a from long_sequence(10))")
                .ddl("create table x as " +
                        "(" +
                        "select" +
                        " rnd_double(0)*100 a," +
                        " rnd_symbol(5,4,4,1) b," +
                        " timestamp_sequence(0, 100000000000) k" +
                        " from" +
                        " long_sequence(20)" +
                        "),index(b) timestamp(k) partition by DAY")
                .timestamp("k")
                .mutateWith("insert into x select * from (" +
                        "select" +
                        " rnd_double(0)*100," +
                        " 'ABC'," +
                        " to_timestamp('1971', 'yyyy') t" +
                        " from long_sequence(1)" +
                        ") timestamp(t)")
                .returns(null, """
                        a\tb\tk
                        56.594291398612405\tABC\t1971-01-01T00:00:00.000000Z
                        """);
    }

    @Test
    public void testFilterOnSubQueryIndexedUnderTimestampRequirement() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE xi (ts TIMESTAMP, k SYMBOL INDEX, a LONG) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO xi VALUES
                        ('2024-01-01T00:00:00', 'k1', 1),
                        ('2024-01-01T00:30:00', 'k2', 2),
                        ('2024-01-01T00:45:00', 'k1', 5),
                        ('2024-01-01T01:00:00', 'k3', 3),
                        ('2024-01-01T02:00:00', 'k1', 4)
                    """);
            // a table with no designated timestamp, which a plan of it cannot give
            execute("CREATE TABLE keys (k SYMBOL, v LONG)");
            execute("INSERT INTO keys VALUES ('k1', 1), ('k2', 0), ('k3', 5)");
            // The sub-query of an IN whose values a scan looks up in the index of k requires no timestamp of its
            // source, as the ASOF JOIN and the SAMPLE BY require the timestamp of the scan, not of the sub-query.
            assertQuery("SELECT l.ts, l.k, l.a, r.a ra FROM xi l ASOF JOIN xi r ON (k) WHERE l.k IN (SELECT k FROM keys WHERE v > 0)")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .withPlanContaining("FilterOnSubQuery")
                    .withBatchPlan("""
                            ---------------------------------------------------
                            | Id | Operation                | Table | Workers |
                            ---------------------------------------------------
                            |  0 | Projection               |       |       1 |
                            |* 1 | └─Asof Join Frame Lookup |       |       1 |
                            |* 2 |   ├─Index Scan           | xi    |       1 |
                            |  3 |   │ └─Subquery #1        |       |       1 |
                            |  4 |   │   └─Projection       |       |       1 |
                            |* 5 |   │     └─Table Scan     | keys  |       1 |
                            |  6 |   └─Table Scan           | xi    |       1 |
                            ---------------------------------------------------
                            
                              0 - columns: [l.ts, l.k, l.a, r.a AS ra]
                              1 - condition: l.k = r.k
                              2 - keys: k IN (subquery #1)
                              4 - columns: [k]
                              5 - filter: v > 0
                            
                            Note
                              - output ordered by ts
                            """)
                    .returns("""
                            ts\tk\ta\tra
                            2024-01-01T00:00:00.000000Z\tk1\t1\t1
                            2024-01-01T00:45:00.000000Z\tk1\t5\t5
                            2024-01-01T01:00:00.000000Z\tk3\t3\t3
                            2024-01-01T02:00:00.000000Z\tk1\t4\t4
                            """);
            assertQuery("SELECT ts, count() FROM xi WHERE k IN (SELECT k FROM keys WHERE v > 0) SAMPLE BY 1h ALIGN TO FIRST OBSERVATION")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .withPlanContaining("FilterOnSubQuery")
                    .withBatchPlan("""
                            ---------------------------------------------
                            | Id | Operation          | Table | Workers |
                            ---------------------------------------------
                            |  0 | Sample By          |       |       1 |
                            |* 1 | └─Index Scan       | xi    |       1 |
                            |  2 |   └─Subquery #1    |       |       1 |
                            |  3 |     └─Projection   |       |       1 |
                            |* 4 |       └─Table Scan | keys  |       1 |
                            ---------------------------------------------
                            
                              0 - stride: 1h
                                  keys: [ts]
                                  values: [count()]
                                  align: first observation
                              1 - keys: k IN (subquery #1)
                              3 - columns: [k]
                              4 - filter: v > 0
                            
                            Note
                              - output ordered by ts
                            """)
                    .returns("""
                            ts\tcount
                            2024-01-01T00:00:00.000000Z\t2
                            2024-01-01T01:00:00.000000Z\t1
                            2024-01-01T02:00:00.000000Z\t1
                            """);
            // and so does the one of a LATEST ON
            assertQuery("SELECT l.ts, l.k, l.a, r.a ra FROM (SELECT * FROM xi WHERE k IN (SELECT k FROM keys WHERE v > 0) LATEST ON ts PARTITION BY k) l ASOF JOIN xi r ON (k)")
                    .noLeakCheck()
                    .timestamp("ts")
                    .noRandomAccess()
                    .expectSize()
                    .withPlanContaining("LatestBySubQuery")
                    .withBatchPlan("""
                            ---------------------------------------------------
                            | Id | Operation                | Table | Workers |
                            ---------------------------------------------------
                            |  0 | Projection               |       |       1 |
                            |* 1 | └─Asof Join Frame Lookup |       |       1 |
                            |  2 |   ├─Latest By            |       |       1 |
                            |* 3 |   │ └─Index Scan         | xi    |       1 |
                            |  4 |   │   └─Subquery #1      |       |       1 |
                            |  5 |   │     └─Projection     |       |       1 |
                            |* 6 |   │       └─Table Scan   | keys  |       1 |
                            |  7 |   └─Table Scan           | xi    |       1 |
                            ---------------------------------------------------
                            
                              0 - columns: [l.ts, l.k, l.a, r.a AS ra]
                              1 - condition: l.k = r.k
                              2 - keys: [k]
                                  timestamp: ts
                              3 - keys: k IN (subquery #1)
                                  order: ts desc
                              5 - columns: [k]
                              6 - filter: v > 0
                            
                            Note
                              - output ordered by ts
                            """)
                    .returns("""
                            ts\tk\ta\tra
                            2024-01-01T01:00:00.000000Z\tk3\t3\t3
                            2024-01-01T02:00:00.000000Z\tk1\t4\t4
                            """);
        });
    }

    @Test
    public void testFilterOnSymInList() throws Exception {
        // no index
        final String expected = """
                a\tb\tk
                11.427984775756228\t\t1970-01-01T00:00:00.000000Z
                23.90529010846525\tRXGZ\t1970-01-03T07:33:20.000000Z
                87.99634725391621\t\t1970-01-05T15:06:40.000000Z
                32.881769076795045\t\t1970-01-06T18:53:20.000000Z
                97.71103146051203\tHYRX\t1970-01-07T22:40:00.000000Z
                57.93466326862211\t\t1970-01-10T06:13:20.000000Z
                12.026122412833129\tHYRX\t1970-01-11T10:00:00.000000Z
                26.922103479744898\t\t1970-01-13T17:33:20.000000Z
                52.98405941762054\t\t1970-01-14T21:20:00.000000Z
                97.5019885372507\t\t1970-01-17T04:53:20.000000Z
                80.01121139739173\t\t1970-01-19T12:26:40.000000Z
                92.050039469858\t\t1970-01-20T16:13:20.000000Z
                45.6344569609078\t\t1970-01-21T20:00:00.000000Z
                40.455469747939254\t\t1970-01-22T23:46:40.000000Z
                """;

        assertQuery("select * from x where b in ('RXGZ', 'HYRX', null, 'QZT')")
                .ddl("create table x as " +
                        "(" +
                        "select" +
                        " rnd_double(0)*100 a," +
                        " rnd_symbol(5,4,4,1) b," +
                        " timestamp_sequence(0, 100000000000) k" +
                        " from" +
                        " long_sequence(20)" +
                        ") timestamp(k) partition by DAY")
                .timestamp("k")
                .mutateWith("insert into x select * from (" +
                        "select" +
                        " rnd_double(0)*100," +
                        " 'QZT'," +
                        " to_timestamp('1971', 'yyyy') t" +
                        " from long_sequence(1)" +
                        ") timestamp(t)")
                .returns(expected, """
                        a\tb\tk
                        11.427984775756228\t\t1970-01-01T00:00:00.000000Z
                        23.90529010846525\tRXGZ\t1970-01-03T07:33:20.000000Z
                        87.99634725391621\t\t1970-01-05T15:06:40.000000Z
                        32.881769076795045\t\t1970-01-06T18:53:20.000000Z
                        97.71103146051203\tHYRX\t1970-01-07T22:40:00.000000Z
                        57.93466326862211\t\t1970-01-10T06:13:20.000000Z
                        12.026122412833129\tHYRX\t1970-01-11T10:00:00.000000Z
                        26.922103479744898\t\t1970-01-13T17:33:20.000000Z
                        52.98405941762054\t\t1970-01-14T21:20:00.000000Z
                        97.5019885372507\t\t1970-01-17T04:53:20.000000Z
                        80.01121139739173\t\t1970-01-19T12:26:40.000000Z
                        92.050039469858\t\t1970-01-20T16:13:20.000000Z
                        45.6344569609078\t\t1970-01-21T20:00:00.000000Z
                        40.455469747939254\t\t1970-01-22T23:46:40.000000Z
                        56.594291398612405\tQZT\t1971-01-01T00:00:00.000000Z
                        """);
    }

    @Test
    public void testFilterOnValues() throws Exception {
        final String expected1 = """
                a\tb\tk
                11.427984775756228\t\t1970-01-01T00:00:00.000000Z
                70.94360487171201\tPEHN\t1970-01-01T00:50:00.000000Z
                87.99634725391621\t\t1970-01-01T01:06:40.000000Z
                32.881769076795045\t\t1970-01-01T01:23:20.000000Z
                97.71103146051203\tHYRX\t1970-01-01T01:40:00.000000Z
                81.46807944500559\tPEHN\t1970-01-01T01:56:40.000000Z
                57.93466326862211\t\t1970-01-01T02:13:20.000000Z
                12.026122412833129\tHYRX\t1970-01-01T02:30:00.000000Z
                26.922103479744898\t\t1970-01-01T03:03:20.000000Z
                52.98405941762054\t\t1970-01-01T03:20:00.000000Z
                84.45258177211063\tPEHN\t1970-01-01T03:36:40.000000Z
                97.5019885372507\t\t1970-01-01T03:53:20.000000Z
                49.00510449885239\tPEHN\t1970-01-01T04:10:00.000000Z
                80.01121139739173\t\t1970-01-01T04:26:40.000000Z
                92.050039469858\t\t1970-01-01T04:43:20.000000Z
                45.6344569609078\t\t1970-01-01T05:00:00.000000Z
                40.455469747939254\t\t1970-01-01T05:16:40.000000Z
                """;

        assertQuery("select * from x o where o.b in ('HYRX','PEHN', null, 'ABCD')")
                .ddl("create table x as (select rnd_double(0)*100 a, rnd_symbol(5,4,4,1) b, timestamp_sequence(0, 1000000000) k from long_sequence(20)), index(b)")
                .mutateWith("insert into x (a,b)" +
                        " select" +
                        " rnd_double(0)*100," +
                        " rnd_symbol('HYRX','PEHN', null, 'ABCD')" +
                        " from" +
                        " long_sequence(10)")
                .returns(expected1, expected1 +
                        "56.594291398612405\tHYRX\t\n" +
                        "68.21660861001273\tPEHN\t\n" +
                        "96.44183832564399\t\t\n" +
                        "11.585982949541474\tABCD\t\n" +
                        "81.64182592467493\tABCD\t\n" +
                        "54.49155021518948\tPEHN\t\n" +
                        "76.9238189433781\tABCD\t\n" +
                        "49.42890511958454\tHYRX\t\n" +
                        "65.51335839796312\tABCD\t\n" +
                        "28.20020716674768\tABCD\t\n");
    }

    @Test
    public void testFilterOnValuesAndFilter() throws Exception {
        TestMatchFunctionFactory.clear();
        assertQuery("select * from x o where o.b in ('HYRX','PEHN', null) and a < 50 and test_match()")
                .ddl("create table x as (" +
                        "select" +
                        " rnd_double(0)*100 a," +
                        " rnd_symbol(5,4,4,1) b," +
                        " timestamp_sequence(0, 1000000000) k" +
                        " from long_sequence(20)" +
                        ")," +
                        " index(b)")
                .mutateWith("insert into x (a,b)" +
                        " select" +
                        " rnd_double(0)*100," +
                        " rnd_symbol(5,4,4,1)" +
                        " from" +
                        " long_sequence(10)")
                .returns("""
                        a\tb\tk
                        11.427984775756228\t\t1970-01-01T00:00:00.000000Z
                        32.881769076795045\t\t1970-01-01T01:23:20.000000Z
                        12.026122412833129\tHYRX\t1970-01-01T02:30:00.000000Z
                        26.922103479744898\t\t1970-01-01T03:03:20.000000Z
                        49.00510449885239\tPEHN\t1970-01-01T04:10:00.000000Z
                        45.6344569609078\t\t1970-01-01T05:00:00.000000Z
                        40.455469747939254\t\t1970-01-01T05:16:40.000000Z
                        """, """
                        a\tb\tk
                        11.427984775756228\t\t1970-01-01T00:00:00.000000Z
                        32.881769076795045\t\t1970-01-01T01:23:20.000000Z
                        12.026122412833129\tHYRX\t1970-01-01T02:30:00.000000Z
                        26.922103479744898\t\t1970-01-01T03:03:20.000000Z
                        49.00510449885239\tPEHN\t1970-01-01T04:10:00.000000Z
                        45.6344569609078\t\t1970-01-01T05:00:00.000000Z
                        40.455469747939254\t\t1970-01-01T05:16:40.000000Z
                        44.80468966861358\t\t
                        """);
        Assert.assertTrue(TestMatchFunctionFactory.assertAPI(sqlExecutionContext));
    }

    @Test
    public void testFilterOnValuesAndInterval() throws Exception {
        assertQuery("select * from x o where o.b in ('HYRX','PEHN', null) and k IN '1970-01-01T03:36:40;45m'")
                .ddl("create table x as " +
                        "(" +
                        "select" +
                        " rnd_double(0)*100 a," +
                        " rnd_symbol(5,4,4,1) b," +
                        " timestamp_sequence(0, 1000000000) k" +
                        " from long_sequence(20)" +
                        "), index(b) timestamp(k)")
                .timestamp("k")
                .returns("""
                        a\tb\tk
                        84.45258177211063\tPEHN\t1970-01-01T03:36:40.000000Z
                        97.5019885372507\t\t1970-01-01T03:53:20.000000Z
                        49.00510449885239\tPEHN\t1970-01-01T04:10:00.000000Z
                        """);
    }

    @Test
    public void testFilterOnValuesDeferred() throws Exception {
        assertQuery("select * from x o where o.b in ('ABCD', 'XYZ')")
                .ddl("create table x as (select rnd_double(0)*100 a, rnd_symbol(5,4,4,1) b, timestamp_sequence(0, 1000000000) k from long_sequence(20)), index(b)")
                .mutateWith("insert into x (a,b)" +
                        " select" +
                        " rnd_double(0)*100," +
                        " rnd_symbol('HYRX','PEHN', null, 'ABCD')" +
                        " from" +
                        " long_sequence(10)")
                .returns(null, """
                        a\tb\tk
                        11.585982949541474\tABCD\t
                        81.64182592467493\tABCD\t
                        76.9238189433781\tABCD\t
                        65.51335839796312\tABCD\t
                        28.20020716674768\tABCD\t
                        """);
    }

    @Test
    public void testFilterSingleKeyValue() throws Exception {
        final String expected = """
                a\tb
                11.427984775756228\tHYRX
                52.98405941762054\tHYRX
                40.455469747939254\tHYRX
                72.30015763133606\tHYRX
                """;
        assertQuery("select * from x where b = 'HYRX'")
                .ddl("create table x as (select rnd_double(0)*100 a, rnd_symbol(5,4,4,0) b from long_sequence(20)), index(b)")
                .mutateWith("insert into x select" +
                        " rnd_double(0)*100," +
                        " 'HYRX'" +
                        " from long_sequence(2)")
                .returns(expected, expected +
                        "75.88175403454873\tHYRX\n" +
                        "57.78947915182423\tHYRX\n");
    }

    @Test
    public void testFilterSingleKeyValueAndField() throws Exception {
        TestMatchFunctionFactory.clear();

        final String expected = """
                a\tb
                52.98405941762054\tHYRX
                72.30015763133606\tHYRX
                """;
        assertQuery("select * from x where b = 'HYRX' and a > 41 and test_match()")
                .ddl("create table x as (select rnd_double(0)*100 a, rnd_symbol(5,4,4,0) b from long_sequence(20)), index(b)")
                .mutateWith("insert into x select" +
                        " rnd_double(0)*100," +
                        " 'HYRX'" +
                        " from long_sequence(2)")
                .returns(expected, expected +
                        "75.88175403454873\tHYRX\n" +
                        "57.78947915182423\tHYRX\n");
        Assert.assertTrue(TestMatchFunctionFactory.assertAPI(sqlExecutionContext));
    }

    @Test
    public void testFilterSingleNonExistingSymbol() throws Exception {
        assertQuery("select * from x where b = 'ABC'")
                .ddl("create table x as (select rnd_double(0)*100 a, rnd_symbol(5,4,4,0) b from long_sequence(20)), index(b)")
                .mutateWith("insert into x select" +
                        " rnd_double(0)*100," +
                        " 'ABC'" +
                        " from long_sequence(2)")
                .returns(null, """
                        a\tb
                        75.88175403454873\tABC
                        57.78947915182423\tABC
                        """);
    }

    @Test
    public void testFilterSingleNonExistingSymbolAndFilter() throws Exception {
        TestMatchFunctionFactory.clear();
        assertMemoryLeak(() -> {
            assertQuery("select * from x where b = 'ABC' and a > 30 and test_match()")
                    .ddl("create table x as (select rnd_double(0)*100 a, rnd_symbol(5,4,4,0) b from long_sequence(20)), index(b)")
                    .noLeakCheck()
                    .mutateWith("insert into x select" +
                            " rnd_double(0)*100," +
                            " 'ABC'" +
                            " from long_sequence(2)")
                    .returns(null, """
                            a\tb
                            75.88175403454873\tABC
                            57.78947915182423\tABC
                            """);
            Assert.assertTrue(TestMatchFunctionFactory.assertAPI(sqlExecutionContext));
        });
    }

    @Test
    public void testFilterSubQuery() throws Exception {
        // no index
        final String expected = """
                a\tb\tk
                11.427984775756228\t\t1970-01-01T00:00:00.000000Z
                23.90529010846525\tRXGZ\t1970-01-03T07:33:20.000000Z
                87.99634725391621\t\t1970-01-05T15:06:40.000000Z
                32.881769076795045\t\t1970-01-06T18:53:20.000000Z
                97.71103146051203\tHYRX\t1970-01-07T22:40:00.000000Z
                57.93466326862211\t\t1970-01-10T06:13:20.000000Z
                12.026122412833129\tHYRX\t1970-01-11T10:00:00.000000Z
                26.922103479744898\t\t1970-01-13T17:33:20.000000Z
                52.98405941762054\t\t1970-01-14T21:20:00.000000Z
                97.5019885372507\t\t1970-01-17T04:53:20.000000Z
                80.01121139739173\t\t1970-01-19T12:26:40.000000Z
                92.050039469858\t\t1970-01-20T16:13:20.000000Z
                45.6344569609078\t\t1970-01-21T20:00:00.000000Z
                40.455469747939254\t\t1970-01-22T23:46:40.000000Z
                """;

        assertQuery("select * from x where b in (select list('RXGZ', 'HYRX', null) a from long_sequence(10))")
                .ddl("create table x as " +
                        "(" +
                        "select" +
                        " rnd_double(0)*100 a," +
                        " rnd_symbol(5,4,4,1) b," +
                        " timestamp_sequence(0, 100000000000) k" +
                        " from" +
                        " long_sequence(20)" +
                        ") timestamp(k) partition by DAY")
                .timestamp("k")
                .mutateWith("insert into x select * from (" +
                        "select" +
                        " rnd_double(0)*100," +
                        " 'RXGZ'," +
                        " to_timestamp('1971', 'yyyy') t" +
                        " from long_sequence(1)" +
                        ") timestamp(t)")
                .returns(expected, expected +
                        "56.594291398612405\tRXGZ\t1971-01-01T00:00:00.000000Z\n");
    }

    @Test
    public void testFilterSubQueryAddSymbol() throws Exception {
        // no index
        final String expected = """
                a\tb\tk
                11.427984775756228\t\t1970-01-01T00:00:00.000000Z
                23.90529010846525\tRXGZ\t1970-01-03T07:33:20.000000Z
                87.99634725391621\t\t1970-01-05T15:06:40.000000Z
                32.881769076795045\t\t1970-01-06T18:53:20.000000Z
                97.71103146051203\tHYRX\t1970-01-07T22:40:00.000000Z
                57.93466326862211\t\t1970-01-10T06:13:20.000000Z
                12.026122412833129\tHYRX\t1970-01-11T10:00:00.000000Z
                26.922103479744898\t\t1970-01-13T17:33:20.000000Z
                52.98405941762054\t\t1970-01-14T21:20:00.000000Z
                97.5019885372507\t\t1970-01-17T04:53:20.000000Z
                80.01121139739173\t\t1970-01-19T12:26:40.000000Z
                92.050039469858\t\t1970-01-20T16:13:20.000000Z
                45.6344569609078\t\t1970-01-21T20:00:00.000000Z
                40.455469747939254\t\t1970-01-22T23:46:40.000000Z
                """;

        assertQuery("select * from x where b in (select list('RXGZ', 'HYRX', 'ABC', null) a from long_sequence(10))")
                .ddl("create table x as " +
                        "(" +
                        "select" +
                        " rnd_double(0)*100 a," +
                        " rnd_symbol(5,4,4,1) b," +
                        " timestamp_sequence(0, 100000000000) k" +
                        " from" +
                        " long_sequence(20)" +
                        ") timestamp(k) partition by DAY")
                .timestamp("k")
                .mutateWith("insert into x select * from (" +
                        "select" +
                        " rnd_double(0)*100," +
                        " 'ABC'," +
                        " to_timestamp('1971', 'yyyy') t" +
                        " from long_sequence(1)" +
                        ") timestamp(t)")
                .returns(expected, expected +
                        "56.594291398612405\tABC\t1971-01-01T00:00:00.000000Z\n");
    }

    @Test
    public void testFilterSubQueryStrColumn() throws Exception {
        // no index
        final String expected = """
                a\tb\tk
                11.427984775756228\t\t1970-01-01T00:00:00.000000Z
                23.90529010846525\tRXGZ\t1970-01-03T07:33:20.000000Z
                87.99634725391621\t\t1970-01-05T15:06:40.000000Z
                32.881769076795045\t\t1970-01-06T18:53:20.000000Z
                97.71103146051203\tHYRX\t1970-01-07T22:40:00.000000Z
                57.93466326862211\t\t1970-01-10T06:13:20.000000Z
                12.026122412833129\tHYRX\t1970-01-11T10:00:00.000000Z
                26.922103479744898\t\t1970-01-13T17:33:20.000000Z
                52.98405941762054\t\t1970-01-14T21:20:00.000000Z
                97.5019885372507\t\t1970-01-17T04:53:20.000000Z
                80.01121139739173\t\t1970-01-19T12:26:40.000000Z
                92.050039469858\t\t1970-01-20T16:13:20.000000Z
                45.6344569609078\t\t1970-01-21T20:00:00.000000Z
                40.455469747939254\t\t1970-01-22T23:46:40.000000Z
                """;

        assertQuery("select * from x where b in (select list('RXGZ', 'HYRX', null) a from long_sequence(10))")
                .ddl("create table x as " +
                        "(" +
                        "select" +
                        " rnd_double(0)*100 a," +
                        " rnd_symbol(5,4,4,1) b," +
                        " timestamp_sequence(0, 100000000000) k" +
                        " from" +
                        " long_sequence(20)" +
                        ") timestamp(k) partition by DAY")
                .timestamp("k")
                .mutateWith("insert into x select * from (" +
                        "select" +
                        " rnd_double(0)*100," +
                        " 'RXGZ'," +
                        " to_timestamp('1971', 'yyyy') t" +
                        " from long_sequence(1)" +
                        ") timestamp(t)")
                .returns(expected, expected +
                        "56.594291398612405\tRXGZ\t1971-01-01T00:00:00.000000Z\n");
    }

    @Test
    public void testFilterTimestamps() throws Exception {
        // ts
        // 2022-03-22 10:00:00.0
        // 2022-03-23 10:00:00.0
        // 2022-03-24 10:00:00.0
        // 2022-03-25 10:00:00.0
        // 2022-03-26 10:00:00.0
        // 2022-03-27 10:00:00.0
        // 2022-03-28 10:00:00.0
        // 2022-03-29 10:00:00.0
        // 2022-03-30 10:00:00.0
        // 2022-03-31 10:00:00.0
        setCurrentMicros(1649186452792000L); // '2022-04-05T19:20:52.792Z'
        assertQuery("""
                SELECT min(ts), max(ts)
                FROM tab
                WHERE ts >= '2022-03-23T08:00:00.000000Z' AND ts < '2022-03-25T10:00:00.000000Z' AND ts > dateadd('d', -10, systimestamp())""")
                .ddl("""
                        CREATE TABLE tab AS (
                            SELECT dateadd('d', CAST(-(10-x) AS INT) , '2022-03-31T10:00:00.000000Z') AS ts\s
                            FROM long_sequence(10)
                        ) TIMESTAMP(ts) PARTITION BY DAY""")
                .noRandomAccess()
                .expectSize()
                .returns("""
                        min\tmax
                        \t
                        """);

        execute("drop table tab");

        assertQuery("""
                SELECT min(ts), max(ts)
                 FROM tab
                 WHERE ts >= '2022-03-23T08:00:00.000000Z' AND ts < '2022-03-25T10:00:00.000000Z' AND ts > dateadd('d', -10, now())""")
                .ddl("""
                        CREATE TABLE tab AS (
                            SELECT dateadd('d', CAST(-(10-x) AS INT) , '2022-03-31T10:00:00.000000Z') AS ts\s
                            FROM long_sequence(10)
                        ) TIMESTAMP(ts) PARTITION BY DAY""")
                .noRandomAccess()
                .expectSize()
                .returns("""
                        min\tmax
                        \t
                        """);
    }

    @Test
    public void testFilterWithIndexedBindVariableIndexedSymbol() throws Exception {
        bindVariableService.clear();
        bindVariableService.setStr(0, "HYRX");
        testFilterWithSymbolBindVariable("select * from x where b = $1 and a != 0", true);
    }

    @Test
    public void testFilterWithIndexedBindVariableNonIndexedSymbol() throws Exception {
        bindVariableService.clear();
        bindVariableService.setStr(0, "HYRX");
        testFilterWithSymbolBindVariable("select * from x where b = $1 and a != 0", false);
    }

    @Test
    public void testFilterWithIndexedBindVariableSingleIndexedSymbol() throws Exception {
        bindVariableService.clear();
        bindVariableService.setStr(0, "HYRX");
        testFilterWithSymbolBindVariable("select * from x where b = $1", true);
    }

    @Test
    public void testFilterWithIndexedBindVariableSingleNonIndexedSymbol() throws Exception {
        bindVariableService.clear();
        bindVariableService.setStr(0, "HYRX");
        testFilterWithSymbolBindVariable("select * from x where b = $1", false);
    }

    @Test
    public void testFilterWithNamedBindVariableIndexedSymbol() throws Exception {
        bindVariableService.clear();
        bindVariableService.setStr("b", "HYRX");
        testFilterWithSymbolBindVariable("select * from x where b = :b and a != 0", true);
    }

    @Test
    public void testFilterWithNamedBindVariableNonIndexedSymbol() throws Exception {
        bindVariableService.clear();
        bindVariableService.setStr("b", "HYRX");
        testFilterWithSymbolBindVariable("select * from x where b = :b and a != 0", false);
    }

    @Test
    public void testFilterWithNamedBindVariableSingleIndexedSymbol() throws Exception {
        bindVariableService.clear();
        bindVariableService.setStr("b", "HYRX");
        testFilterWithSymbolBindVariable("select * from x where b = :b", true);
    }

    @Test
    public void testFilterWithNamedBindVariableSingleNonIndexedSymbol() throws Exception {
        bindVariableService.clear();
        bindVariableService.setStr("b", "HYRX");
        testFilterWithSymbolBindVariable("select * from x where b = :b", false);
    }

    @Test
    public void testFilterWrongType() throws Exception {
        assertQuery("select * from x where b - a")
                .ddl("create table x as " +
                        "(" +
                        "select" +
                        " rnd_double(0) a," +
                        " rnd_double(0) b," +
                        " rnd_symbol(5,4,4,1) c" +
                        " from long_sequence(10)" +
                        "), index(c)")
                .fails(24, "boolean expression expected");
    }

    @Test
    public void testFunctionArgsImplicitCast() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t1(c0 INT, c1 SYMBOL, c2 STRING, c3 VARCHAR, c4 LONG, c5 DOUBLE);");
            execute("INSERT INTO t1(c0, c1) VALUES (1, '2012-01-01');");

            assertQuery("SELECT t1.c0, t1.c1 FROM t1 WHERE (t1.c1 > t1.c0);")
                    .returns("c0\tc1\n");
            assertQuery("SELECT t1.c0, t1.c1 FROM t1 WHERE (t1.c1 > t1.c2);")
                    .returns("c0\tc1\n");
            assertQuery("SELECT t1.c0, t1.c1 FROM t1 WHERE (t1.c1 > t1.c3);")
                    .returns("c0\tc1\n");
            assertQuery("SELECT t1.c0, t1.c1 FROM t1 WHERE (t1.c1 > t1.c4);")
                    .returns("c0\tc1\n");
            assertQuery("SELECT t1.c0, t1.c1 FROM t1 WHERE (t1.c1 > t1.c5);")
                    .fails(41, "there is no matching operator `>` with the argument types: SYMBOL > DOUBLE");
        });

        assertMemoryLeak(() -> {
            execute("CREATE TABLE uuid_str (c1 uuid, c2 string);");
            execute("INSERT INTO uuid_str VALUES('a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11', 'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11')");

            assertQuery("SELECT * FROM uuid_str where c1 = c2")
                    .returns("""
                            c1\tc2
                            a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11\ta0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11
                            """);
        });

        assertMemoryLeak(() -> {
            execute("CREATE TABLE varchar_date (c1 varchar, c2 date);");
            execute("INSERT INTO varchar_date VALUES('2025-03-28', '2029-03-28')");

            assertQuery("SELECT * FROM varchar_date where c1 < c2")
                    .returns("""
                            c1\tc2
                            2025-03-28\t2029-03-28T00:00:00.000Z
                            """);
        });

        assertMemoryLeak(() -> {
            execute("CREATE TABLE char_cast (c1 char, c2 short, c3 int, c4 long, c5 float, c6 double);");
            execute("INSERT INTO char_cast VALUES('9', 1, 1, 1, 1, 1)");

            assertQuery("SELECT c1 FROM char_cast where c1 > c2 and c1 > c3 and c1 > c4 and c1 > c5 and c1 > c6")
                    .returns("""
                            c1
                            9
                            """);
        });

        assertMemoryLeak(() -> {
            execute("CREATE TABLE date_double (c1 date, c2 timestamp, c3 double);");
            execute("INSERT INTO date_double VALUES('2025-03-28', '2025-03-29', 100.0)");

            assertQuery("SELECT c3 FROM date_double where c1 < c2 and c2 > c3 and c1 > c3")
                    .returns("""
                            c3
                            100.0
                            """);
        });

        assertMemoryLeak(() -> {
            execute("CREATE TABLE ipv4_str (c1 ipv4, c2 varchar);");
            execute("INSERT INTO ipv4_str VALUES('0.0.0.3', '0.0.0.2')");

            assertQuery("SELECT count(c1) FROM ipv4_str")
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            count
                            1
                            """);
        });

        assertMemoryLeak(() -> {
            assertQuery("SELECT '2' - 1;")
                    .expectSize()
                    .returns("""
                            column
                            1
                            """);

            assertQuery("SELECT '256' - 1;")
                    .expectSize()
                    .returns("""
                            column
                            255
                            """);

            assertQuery("SELECT 'm' -1")
                    .fails(11, "inconvertible value: m [CHAR -> INT]");

            assertQuery("select ~'m'")
                    .fails(7, "inconvertible value: m [CHAR -> INT]");
        });

        assertMemoryLeak(() -> {
            execute("CREATE TABLE x (c1 int);");
            execute("INSERT INTO x VALUES(10)");

            assertQuery("SELECT '1' - c1 FROM x")
                    .expectSize()
                    .returns("""
                            column
                            -9
                            """);
        });
    }

    @Test
    public void testGreaterNoOpFilter() throws Exception {
        assertQuery("select t7.c0 from t7 where t7.c0 > t7.c0")
                .ddl("create table t7 as (select 42 as c0 from long_sequence(1))")
                .returns("c0\n");
    }

    @Test
    public void testGreaterOrEqualsNoOpFilter() throws Exception {
        assertQuery("select t7.c0 from t7 where t7.c0 >= t7.c0")
                .ddl("create table t7 as (select 42 as c0 from long_sequence(1))")
                .returns("""
                        c0
                        42
                        """);
    }

    @Test
    public void testGroupByConstantMatchingColumnName() throws Exception {
        assertQuery("select 'nts', min(nts) from tt where nts > '2020-01-01T00:00:00.000000Z'")
                .ddl("create table tt (dts timestamp, nts timestamp) timestamp(dts)")
                .noRandomAccess()
                .expectSize()
                .mutateWith("insert into tt " +
                        "select timestamp_sequence(1577836800000000L, 10L), timestamp_sequence(1577836800000000L, 10L) " +
                        "from long_sequence(2L)")
                .returns("nts\tmin\nnts\t\n", """
                        nts\tmin
                        nts\t2020-01-01T00:00:00.000010Z
                        """);
    }

    @Test
    public void testGroupByDoesNotDependOnAliases() throws Exception {
        // Here we verify that the same data set is returned no matter what column aliases are in a GROUP BY query.
        assertMemoryLeak(() -> {
            final String expectedData = """
                    a\t60
                    b\t65
                    c\t75
                    """;

            execute("create table x as " +
                    "(" +
                    "select" +
                    " rnd_symbol('a','b','c') s," +
                    " timestamp_sequence(0, 1000000000) k" +
                    " from long_sequence(200)" +
                    ") timestamp(k) partition by DAY");

            assertQuery("select s, count() from x order by s")
                    .noLeakCheck()
                    .expectSize()
                    .returns("s\tcount\n" + expectedData);

            assertQuery("select s as symbol, count() from x order by symbol")
                    .noLeakCheck()
                    .expectSize()
                    .returns("symbol\tcount\n" + expectedData);

            assertQuery("select s as symbol, count() as cnt from x group by symbol order by symbol")
                    .noLeakCheck()
                    .expectSize()
                    .returns("symbol\tcnt\n" + expectedData);
        });
    }

    @Test
    public void testImplicitCastStrToDouble() throws Exception {
        assertQuery("select '100'*price, price from trades")
                .ddl("create table trades as " +
                        "(" +
                        "select" +
                        " rnd_double(42) price," +
                        " rnd_symbol('AA','BB','CC') symbol," +
                        " timestamp_sequence(0, 100000000000) ts" +
                        " from long_sequence(10)" +
                        ") timestamp(ts) partition by day")
                .expectSize()
                .returns("""
                        column\tprice
                        80.43224099968394\t0.8043224099968393
                        28.45577791213847\t0.2845577791213847
                        93.4460485739401\t0.9344604857394011
                        79.05675319675964\t0.7905675319675964
                        88.99286912289664\t0.8899286912289663
                        11.427984775756228\t0.11427984775756228
                        42.17768841969397\t0.4217768841969397
                        72.61136209823621\t0.7261136209823622
                        66.93837147631712\t0.6693837147631712
                        87.56771741121929\t0.8756771741121929
                        """);
    }

    @Test
    public void testInsertMissingQuery() throws Exception {
        assertQuery("insert into x (a,b)")
                .ddl("create table x as (select rnd_double(0)*100 a, rnd_symbol(5,4,4,1) b from long_sequence(20)), index(b)")
                .fails(19, "'select' or 'values' expected");
    }

    @Test
    public void testJoinOnExecutionOrder() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table l as( select x from long_sequence(100) )");
            execute("create table rr as( select x + 50 as y from long_sequence(100) )");

            assertQuery("select x, y from l left join rr on l.x = rr.y and (y > 0 or y > 10)")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            x\ty
                            1\tnull
                            2\tnull
                            3\tnull
                            4\tnull
                            5\tnull
                            6\tnull
                            7\tnull
                            8\tnull
                            9\tnull
                            10\tnull
                            11\tnull
                            12\tnull
                            13\tnull
                            14\tnull
                            15\tnull
                            16\tnull
                            17\tnull
                            18\tnull
                            19\tnull
                            20\tnull
                            21\tnull
                            22\tnull
                            23\tnull
                            24\tnull
                            25\tnull
                            26\tnull
                            27\tnull
                            28\tnull
                            29\tnull
                            30\tnull
                            31\tnull
                            32\tnull
                            33\tnull
                            34\tnull
                            35\tnull
                            36\tnull
                            37\tnull
                            38\tnull
                            39\tnull
                            40\tnull
                            41\tnull
                            42\tnull
                            43\tnull
                            44\tnull
                            45\tnull
                            46\tnull
                            47\tnull
                            48\tnull
                            49\tnull
                            50\tnull
                            51\t51
                            52\t52
                            53\t53
                            54\t54
                            55\t55
                            56\t56
                            57\t57
                            58\t58
                            59\t59
                            60\t60
                            61\t61
                            62\t62
                            63\t63
                            64\t64
                            65\t65
                            66\t66
                            67\t67
                            68\t68
                            69\t69
                            70\t70
                            71\t71
                            72\t72
                            73\t73
                            74\t74
                            75\t75
                            76\t76
                            77\t77
                            78\t78
                            79\t79
                            80\t80
                            81\t81
                            82\t82
                            83\t83
                            84\t84
                            85\t85
                            86\t86
                            87\t87
                            88\t88
                            89\t89
                            90\t90
                            91\t91
                            92\t92
                            93\t93
                            94\t94
                            95\t95
                            96\t96
                            97\t97
                            98\t98
                            99\t99
                            100\t100
                            """);
            assertQuery("select x, y from l right join rr on l.x = rr.y and (y > 0 or y > 10) order by y")
                    .noLeakCheck()
                    .returns("""
                            x\ty
                            51\t51
                            52\t52
                            53\t53
                            54\t54
                            55\t55
                            56\t56
                            57\t57
                            58\t58
                            59\t59
                            60\t60
                            61\t61
                            62\t62
                            63\t63
                            64\t64
                            65\t65
                            66\t66
                            67\t67
                            68\t68
                            69\t69
                            70\t70
                            71\t71
                            72\t72
                            73\t73
                            74\t74
                            75\t75
                            76\t76
                            77\t77
                            78\t78
                            79\t79
                            80\t80
                            81\t81
                            82\t82
                            83\t83
                            84\t84
                            85\t85
                            86\t86
                            87\t87
                            88\t88
                            89\t89
                            90\t90
                            91\t91
                            92\t92
                            93\t93
                            94\t94
                            95\t95
                            96\t96
                            97\t97
                            98\t98
                            99\t99
                            100\t100
                            null\t101
                            null\t102
                            null\t103
                            null\t104
                            null\t105
                            null\t106
                            null\t107
                            null\t108
                            null\t109
                            null\t110
                            null\t111
                            null\t112
                            null\t113
                            null\t114
                            null\t115
                            null\t116
                            null\t117
                            null\t118
                            null\t119
                            null\t120
                            null\t121
                            null\t122
                            null\t123
                            null\t124
                            null\t125
                            null\t126
                            null\t127
                            null\t128
                            null\t129
                            null\t130
                            null\t131
                            null\t132
                            null\t133
                            null\t134
                            null\t135
                            null\t136
                            null\t137
                            null\t138
                            null\t139
                            null\t140
                            null\t141
                            null\t142
                            null\t143
                            null\t144
                            null\t145
                            null\t146
                            null\t147
                            null\t148
                            null\t149
                            null\t150
                            """);
        });
    }

    @Test
    public void testJoinUseNonExistColumn() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE orders ( id LONG, order_ts TIMESTAMP, sym SYMBOL CAPACITY 1024, volume DOUBLE ) TIMESTAMP(order_ts) PARTITION BY DAY;");
            execute("CREATE TABLE prices ( ts TIMESTAMP, sym SYMBOL CAPACITY 1024, bid DOUBLE, ask DOUBLE ) timestamp(ts) PARTITION BY DAY;");
            assertQuery("SELECT o.*, avg(p.bid) avg_big, avg(p.ask) avg_ask FROM orders o LEFT OUTER JOIN prices p ON p.sym = o.sym and p.ts >= dateadd('s', -1, o.ts) and p.ts <= dateadd('s', 1, o.ts);")
                    .noLeakCheck()
                    .fails(136, "Invalid column: ts");
        });
    }

    @Test
    public void testJoinWhereExecutionOrder() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table l as( select x from long_sequence(100) )");
            execute("create table rr as( select x + 50 as y from long_sequence(100) )");

            assertQuery("""
                    select x, y
                    from l left join rr on l.x = rr.y
                    where y > 0 or y > 10""")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            x\ty
                            51\t51
                            52\t52
                            53\t53
                            54\t54
                            55\t55
                            56\t56
                            57\t57
                            58\t58
                            59\t59
                            60\t60
                            61\t61
                            62\t62
                            63\t63
                            64\t64
                            65\t65
                            66\t66
                            67\t67
                            68\t68
                            69\t69
                            70\t70
                            71\t71
                            72\t72
                            73\t73
                            74\t74
                            75\t75
                            76\t76
                            77\t77
                            78\t78
                            79\t79
                            80\t80
                            81\t81
                            82\t82
                            83\t83
                            84\t84
                            85\t85
                            86\t86
                            87\t87
                            88\t88
                            89\t89
                            90\t90
                            91\t91
                            92\t92
                            93\t93
                            94\t94
                            95\t95
                            96\t96
                            97\t97
                            98\t98
                            99\t99
                            100\t100
                            """);

            assertQuery("""
                    select x, y
                    from l right join rr on l.x = rr.y
                    where y > 0 or y > 10
                    order by y""")
                    .noLeakCheck()
                    .returns("""
                            x\ty
                            51\t51
                            52\t52
                            53\t53
                            54\t54
                            55\t55
                            56\t56
                            57\t57
                            58\t58
                            59\t59
                            60\t60
                            61\t61
                            62\t62
                            63\t63
                            64\t64
                            65\t65
                            66\t66
                            67\t67
                            68\t68
                            69\t69
                            70\t70
                            71\t71
                            72\t72
                            73\t73
                            74\t74
                            75\t75
                            76\t76
                            77\t77
                            78\t78
                            79\t79
                            80\t80
                            81\t81
                            82\t82
                            83\t83
                            84\t84
                            85\t85
                            86\t86
                            87\t87
                            88\t88
                            89\t89
                            90\t90
                            91\t91
                            92\t92
                            93\t93
                            94\t94
                            95\t95
                            96\t96
                            97\t97
                            98\t98
                            99\t99
                            100\t100
                            null\t101
                            null\t102
                            null\t103
                            null\t104
                            null\t105
                            null\t106
                            null\t107
                            null\t108
                            null\t109
                            null\t110
                            null\t111
                            null\t112
                            null\t113
                            null\t114
                            null\t115
                            null\t116
                            null\t117
                            null\t118
                            null\t119
                            null\t120
                            null\t121
                            null\t122
                            null\t123
                            null\t124
                            null\t125
                            null\t126
                            null\t127
                            null\t128
                            null\t129
                            null\t130
                            null\t131
                            null\t132
                            null\t133
                            null\t134
                            null\t135
                            null\t136
                            null\t137
                            null\t138
                            null\t139
                            null\t140
                            null\t141
                            null\t142
                            null\t143
                            null\t144
                            null\t145
                            null\t146
                            null\t147
                            null\t148
                            null\t149
                            null\t150
                            """);
        });
    }

    @Test
    public void testLatestByAll() throws Exception {
        assertQuery("select * from x latest on k partition by b")
                .ddl("create table x as " +
                        "(" +
                        "select" +
                        " rnd_double(0)*100 a," +
                        " rnd_symbol(5,4,4,1) b," +
                        " timestamp_sequence(0, 100000000000) k" +
                        " from long_sequence(20)" +
                        ") timestamp(k) partition by DAY")
                .timestamp("k")
                .expectSize()
                .mutateWith("insert into x select * from (" +
                        " select" +
                        " rnd_double(0)*100," +
                        " 'VTJW'," +
                        " to_timestamp('2019', 'yyyy') t" +
                        " from long_sequence(1)" +
                        ") timestamp (t)")
                .returns("""
                        a\tb\tk
                        23.90529010846525\tRXGZ\t1970-01-03T07:33:20.000000Z
                        12.026122412833129\tHYRX\t1970-01-11T10:00:00.000000Z
                        48.820511018586934\tVTJW\t1970-01-12T13:46:40.000000Z
                        49.00510449885239\tPEHN\t1970-01-18T08:40:00.000000Z
                        40.455469747939254\t\t1970-01-22T23:46:40.000000Z
                        """, """
                        a\tb\tk
                        23.90529010846525\tRXGZ\t1970-01-03T07:33:20.000000Z
                        12.026122412833129\tHYRX\t1970-01-11T10:00:00.000000Z
                        49.00510449885239\tPEHN\t1970-01-18T08:40:00.000000Z
                        40.455469747939254\t\t1970-01-22T23:46:40.000000Z
                        56.594291398612405\tVTJW\t2019-01-01T00:00:00.000000Z
                        """);
    }

    @Test
    public void testLatestByAllBool() throws Exception {
        assertQuery("select * from x latest on k partition by b")
                .ddl("create table x as " +
                        "(" +
                        "select * from" +
                        "(" +
                        " select" +
                        " rnd_double(0)*100 a," +
                        " rnd_boolean() b," +
                        " timestamp_sequence(0, 100000000000) k" +
                        " from long_sequence(20) " +
                        ")" +
                        ") timestamp(k) partition by DAY")
                .timestamp("k")
                .expectSize()
                .mutateWith("insert into x select * from (" +
                        " select" +
                        " rnd_double(0)*100," +
                        " false," +
                        " to_timestamp('2019', 'yyyy') t" +
                        " from long_sequence(1)" +
                        ") timestamp (t)")
                .returns("""
                        a\tb\tk
                        97.55263540567968\ttrue\t1970-01-20T16:13:20.000000Z
                        37.62501709498378\tfalse\t1970-01-22T23:46:40.000000Z
                        """, """
                        a\tb\tk
                        97.55263540567968\ttrue\t1970-01-20T16:13:20.000000Z
                        24.59345277606021\tfalse\t2019-01-01T00:00:00.000000Z
                        """);
    }

    @Test
    public void testLatestByAllConstantFilter() throws Exception {
        final String expected = """
                a\tb\tk
                23.90529010846525\tRXGZ\t1970-01-03T07:33:20.000000Z
                12.026122412833129\tHYRX\t1970-01-11T10:00:00.000000Z
                48.820511018586934\tVTJW\t1970-01-12T13:46:40.000000Z
                49.00510449885239\tPEHN\t1970-01-18T08:40:00.000000Z
                40.455469747939254\t\t1970-01-22T23:46:40.000000Z
                """;
        assertQuery("select * from x where 6 < 10 latest on k partition by b")
                .ddl("create table x as " +
                        "(" +
                        "select" +
                        " rnd_double(0)*100 a," +
                        " rnd_symbol(5,4,4,1) b," +
                        " timestamp_sequence(0, 100000000000) k" +
                        " from" +
                        " long_sequence(20)" +
                        ") timestamp(k) partition by DAY")
                .timestamp("k")
                .expectSize()
                .mutateWith("insert into x select * from (" +
                        " select" +
                        " rnd_double(0)*100," +
                        " 'VTJW'," +
                        " to_timestamp('2019', 'yyyy') t" +
                        " from long_sequence(1)" +
                        ") timestamp (t)")
                .returns(expected, """
                        a\tb\tk
                        23.90529010846525\tRXGZ\t1970-01-03T07:33:20.000000Z
                        12.026122412833129\tHYRX\t1970-01-11T10:00:00.000000Z
                        49.00510449885239\tPEHN\t1970-01-18T08:40:00.000000Z
                        40.455469747939254\t\t1970-01-22T23:46:40.000000Z
                        56.594291398612405\tVTJW\t2019-01-01T00:00:00.000000Z
                        """);
    }

    @Test
    public void testLatestByAllFilter() throws Exception {
        final String expected = """
                a\tb\tk
                97.71103146051203\tHYRX\t1970-01-07T22:40:00.000000Z
                48.820511018586934\tVTJW\t1970-01-12T13:46:40.000000Z
                49.00510449885239\tPEHN\t1970-01-18T08:40:00.000000Z
                40.455469747939254\t\t1970-01-22T23:46:40.000000Z
                """;
        assertQuery("select * from x where a > 40 latest on k partition by b")
                .ddl("create table x as " +
                        "(" +
                        "select" +
                        " rnd_double(0)*100 a," +
                        " rnd_symbol(5,4,4,1) b," +
                        " timestamp_sequence(0, 100000000000) k" +
                        " from" +
                        " long_sequence(20)" +
                        ") timestamp(k) partition by DAY")
                .timestamp("k")
                .expectSize()
                .mutateWith("insert into x select * from (" +
                        " select" +
                        " rnd_double(0)*100," +
                        " 'VTJW'," +
                        " to_timestamp('2019', 'yyyy') t" +
                        " from long_sequence(1)" +
                        ") timestamp (t)")
                .returns(expected, """
                        a\tb\tk
                        97.71103146051203\tHYRX\t1970-01-07T22:40:00.000000Z
                        49.00510449885239\tPEHN\t1970-01-18T08:40:00.000000Z
                        40.455469747939254\t\t1970-01-22T23:46:40.000000Z
                        56.594291398612405\tVTJW\t2019-01-01T00:00:00.000000Z
                        """);
    }

    @Test
    public void testLatestByAllIndexed() throws Exception {
        configOverrideUseWithinLatestByOptimisation();

        final String expected = """
                a\tb\tk
                23.90529010846525\tRXGZ\t1970-01-03T07:33:20.000000Z
                12.026122412833129\tHYRX\t1970-01-11T10:00:00.000000Z
                48.820511018586934\tVTJW\t1970-01-12T13:46:40.000000Z
                49.00510449885239\tPEHN\t1970-01-18T08:40:00.000000Z
                40.455469747939254\t\t1970-01-22T23:46:40.000000Z
                """;
        assertQuery("select * from x latest on k partition by b")
                .ddl("create table x as " +
                        "(" +
                        "select" +
                        " rnd_double(0)*100 a," +
                        " rnd_symbol(5,4,4,1) b," +
                        " timestamp_sequence(0, 100000000000) k" +
                        " from" +
                        " long_sequence(20)" +
                        "), index(b) timestamp(k) partition by DAY")
                .timestamp("k")
                .expectSize()
                .mutateWith("insert into x select * from (" +
                        " select" +
                        " rnd_double(0)*100," +
                        " 'VTJW'," +
                        " to_timestamp('2019', 'yyyy') t" +
                        " from long_sequence(1)" +
                        ") timestamp (t)")
                .returns(expected, """
                        a\tb\tk
                        23.90529010846525\tRXGZ\t1970-01-03T07:33:20.000000Z
                        12.026122412833129\tHYRX\t1970-01-11T10:00:00.000000Z
                        49.00510449885239\tPEHN\t1970-01-18T08:40:00.000000Z
                        40.455469747939254\t\t1970-01-22T23:46:40.000000Z
                        56.594291398612405\tVTJW\t2019-01-01T00:00:00.000000Z
                        """);
    }

    @Test
    public void testLatestByAllIndexedConstantFilter() throws Exception {
        final String expected = """
                a\tb\tk
                23.90529010846525\tRXGZ\t1970-01-03T07:33:20.000000Z
                12.026122412833129\tHYRX\t1970-01-11T10:00:00.000000Z
                48.820511018586934\tVTJW\t1970-01-12T13:46:40.000000Z
                49.00510449885239\tPEHN\t1970-01-18T08:40:00.000000Z
                40.455469747939254\t\t1970-01-22T23:46:40.000000Z
                """;
        assertQuery("select * from x where 5 > 2 latest on k partition by b")
                .ddl("create table x as " +
                        "(" +
                        "select" +
                        " rnd_double(0)*100 a," +
                        " rnd_symbol(5,4,4,1) b," +
                        " timestamp_sequence(0, 100000000000) k" +
                        " from long_sequence(20)" +
                        "), index(b) timestamp(k) partition by DAY")
                .timestamp("k")
                .expectSize()
                .mutateWith("insert into x select * from (" +
                        " select" +
                        " rnd_double(0)*100," +
                        " 'VTJW'," +
                        " to_timestamp('2019', 'yyyy') t" +
                        " from long_sequence(1)" +
                        ") timestamp (t)")
                .returns(expected, """
                        a\tb\tk
                        23.90529010846525\tRXGZ\t1970-01-03T07:33:20.000000Z
                        12.026122412833129\tHYRX\t1970-01-11T10:00:00.000000Z
                        49.00510449885239\tPEHN\t1970-01-18T08:40:00.000000Z
                        40.455469747939254\t\t1970-01-22T23:46:40.000000Z
                        56.594291398612405\tVTJW\t2019-01-01T00:00:00.000000Z
                        """);
    }

    @Test
    public void testLatestByAllIndexedExternalFilter() throws Exception {
        configOverrideUseWithinLatestByOptimisation();

        final String expected = """
                a\tk\tb
                78.83065830055033\t1970-01-04T11:20:00.000000Z\tVTJW
                51.85631921367574\t1970-01-19T12:26:40.000000Z\tCPSW
                50.25890936351257\t1970-01-20T16:13:20.000000Z\tRXGZ
                72.604681060764\t1970-01-22T23:46:40.000000Z\t
                """;
        assertQuery("select * from (select a,k,b from x latest on k partition by b) where a > 40")
                .ddl("create table x as " +
                        "(" +
                        "select" +
                        " timestamp_sequence(0, 100000000000) k," +
                        " rnd_double(0)*100 a1," +
                        " rnd_double(0)*100 a2," +
                        " rnd_double(0)*100 a3," +
                        " rnd_double(0)*100 a," +
                        " rnd_symbol(5,4,4,1) b" +
                        " from long_sequence(20)" +
                        "), index(b) timestamp(k) partition by DAY")
                .timestamp("k")
                .mutateWith("insert into x select * from (" +
                        " select" +
                        " to_timestamp('2019', 'yyyy') t," +
                        " rnd_double(0)*100," +
                        " rnd_double(0)*100," +
                        " rnd_double(0)*100," +
                        " 46.578761277152225," +
                        " 'VTJW'" +
                        " from long_sequence(1)" +
                        ") timestamp (t)")
                .returns(expected, """
                        a\tk\tb
                        51.85631921367574\t1970-01-19T12:26:40.000000Z\tCPSW
                        50.25890936351257\t1970-01-20T16:13:20.000000Z\tRXGZ
                        72.604681060764\t1970-01-22T23:46:40.000000Z\t
                        46.578761277152225\t2019-01-01T00:00:00.000000Z\tVTJW
                        """);
    }

    @Test
    public void testLatestByAllIndexedFilter() throws Exception {
        final String expected = """
                a\tk\tb
                78.83065830055033\t1970-01-04T11:20:00.000000Z\tVTJW
                95.40069089049732\t1970-01-11T10:00:00.000000Z\tHYRX
                51.85631921367574\t1970-01-19T12:26:40.000000Z\tCPSW
                50.25890936351257\t1970-01-20T16:13:20.000000Z\tRXGZ
                72.604681060764\t1970-01-22T23:46:40.000000Z\t
                """;
        assertQuery("select a,k,b from x where a > 40 latest on k partition by b")
                .ddl("create table x as " +
                        "(" +
                        "select" +
                        " timestamp_sequence(0, 100000000000) k," +
                        " rnd_double(0)*100 a1," +
                        " rnd_double(0)*100 a2," +
                        " rnd_double(0)*100 a3," +
                        " rnd_double(0)*100 a," +
                        " rnd_symbol(5,4,4,1) b" +
                        " from long_sequence(20)" +
                        "), index(b) timestamp(k) partition by DAY")
                .timestamp("k")
                .expectSize()
                .mutateWith("insert into x select * from (" +
                        " select" +
                        " to_timestamp('2019', 'yyyy') t," +
                        " rnd_double(0)*100," +
                        " rnd_double(0)*100," +
                        " rnd_double(0)*100," +
                        " 46.578761277152225," +
                        " 'VTJW'" +
                        " from long_sequence(1)" +
                        ") timestamp (t)")
                .returns(expected, """
                        a\tk\tb
                        95.40069089049732\t1970-01-11T10:00:00.000000Z\tHYRX
                        51.85631921367574\t1970-01-19T12:26:40.000000Z\tCPSW
                        50.25890936351257\t1970-01-20T16:13:20.000000Z\tRXGZ
                        72.604681060764\t1970-01-22T23:46:40.000000Z\t
                        46.578761277152225\t2019-01-01T00:00:00.000000Z\tVTJW
                        """);
    }

    @Test
    public void testLatestByAllIndexedFilterBySymbol() throws Exception {
        final String expected = """
                a\tb\tc\tk
                67.52509547112409\tCPSW\tSXUX\t1970-01-21T20:00:00.000000Z
                """;
        assertQuery("select * from x where c = 'SXUX' latest on k partition by b")
                .ddl("create table x as " +
                        "(" +
                        "select" +
                        " rnd_double(0)*100 a," +
                        " rnd_symbol(5,4,4,1) b," +
                        " rnd_symbol(5,4,4,1) c," +
                        " timestamp_sequence(0, 100000000000) k" +
                        " from long_sequence(20)" +
                        "), index(b) timestamp(k) partition by DAY")
                .timestamp("k")
                .expectSize()
                .mutateWith("insert into x select * from (" +
                        " select" +
                        " rnd_double(0)*100," +
                        " 'VTJW'," +
                        " 'SXUX'," +
                        " to_timestamp('2019', 'yyyy') t" +
                        " from long_sequence(1)" +
                        ") timestamp (t)")
                .returns(expected, """
                        a\tb\tc\tk
                        67.52509547112409\tCPSW\tSXUX\t1970-01-21T20:00:00.000000Z
                        94.41658975532606\tVTJW\tSXUX\t2019-01-01T00:00:00.000000Z
                        """);
    }

    @Test
    public void testLatestByAllIndexedFilterColumnDereference() throws Exception {
        final String expected = """
                b\tk
                RXGZ\t1970-01-12T13:46:40.000000Z
                """;
        assertQuery("select b,k from x where b = 'RXGZ' and k < '1970-01-22' latest on k partition by b")
                .ddl("create table x as " +
                        "(" +
                        "select" +
                        " timestamp_sequence(0, 100000000000) k," +
                        " rnd_symbol(5,4,4,1) b," +
                        " rnd_double(0)*100 a1," +
                        " rnd_double(0)*100 a2" +
                        " from long_sequence(20)" +
                        ") timestamp(k) partition by DAY")
                .timestamp("k")
                .returns(expected);
    }

    @Test
    public void testLatestByAllIndexedFilteredMultiplePartitions() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table trips(id int, vendor symbol index, ts timestamp) timestamp(ts) partition by DAY");
            // insert three partitions
            execute(
                    "insert into trips select " +
                            "rnd_int(), " +
                            "rnd_symbol('KK','ZZ', 'TT'), " +
                            "timestamp_sequence(0, 100000L) " +
                            "from long_sequence(1000)"
            );

            // cast('1970-01-02' as timestamp) produces incorrect timestamp
            execute(
                    "insert into trips select " +
                            "rnd_int(), " +
                            "rnd_symbol('DD','QQ', 'TT'), " +
                            "timestamp_sequence(to_timestamp('1970-01-02', 'yyyy-MM-dd'), 100000L) " +
                            "from long_sequence(1000)"
            );

            execute(
                    "insert into trips select " +
                            "rnd_int(), " +
                            "rnd_symbol('PP','QQ', 'CC'), " +
                            "timestamp_sequence(to_timestamp('1970-01-03', 'yyyy-MM-dd'), 100000L) " +
                            "from long_sequence(1000)"
            );

            assertQuery("trips where id > 0 latest on ts partition by vendor order by ts")
                    .noLeakCheck()
                    .expectSize()
                    .timestamp("ts")
                    .returns("""
                            id\tvendor\tts
                            1878619626\tKK\t1970-01-01T00:01:39.200000Z
                            666152026\tZZ\t1970-01-01T00:01:39.500000Z
                            1093218218\tTT\t1970-01-02T00:01:37.700000Z
                            371958898\tDD\t1970-01-02T00:01:39.900000Z
                            1699760758\tPP\t1970-01-03T00:01:39.100000Z
                            415357759\tCC\t1970-01-03T00:01:39.200000Z
                            1176091947\tQQ\t1970-01-03T00:01:39.400000Z
                            """);
        });
    }

    @Test
    public void testLatestByAllIndexedGeoHash1c() throws Exception {
        configOverrideUseWithinLatestByOptimisation();

        assertMemoryLeak(() -> {
            createGeoHashTable(1);
            assertQuery("select * from pos where hash within(#f, #z, #v) latest on time partition by uuid")
                    .timestamp("time")
                    .sizeMayVary()
                    .noLeakCheck()
                    .returns("""
                            time\tuuid\thash
                            2021-05-10T23:59:59.150000Z\tXXX\tf
                            2021-05-11T00:00:00.083000Z\tYYY\tz
                            2021-05-12T00:00:00.186000Z\tZZZ\tv
                            """);
        });
    }

    @Test
    public void testLatestByAllIndexedGeoHash2c() throws Exception {
        configOverrideUseWithinLatestByOptimisation();

        assertMemoryLeak(() -> {
            createGeoHashTable(2);
            assertQuery("select * from pos where hash within(#f9, #z3, #ve) latest on time partition by uuid")
                    .timestamp("time")
                    .sizeMayVary()
                    .noLeakCheck()
                    .returns("""
                            time\tuuid\thash
                            2021-05-10T23:59:59.150000Z\tXXX\tf9
                            2021-05-11T00:00:00.083000Z\tYYY\tz3
                            2021-05-12T00:00:00.186000Z\tZZZ\tve
                            """);
        });
    }

    @Test
    public void testLatestByAllIndexedGeoHash2cFn() throws Exception {
        configOverrideUseWithinLatestByOptimisation();

        assertMemoryLeak(() -> {
            createGeoHashTable(2);
            assertQuery("select * from pos where hash within(make_geohash(-62, 53.4, 10), #z3, #ve) latest on time partition by uuid")
                    .timestamp("time")
                    .sizeMayVary()
                    .noLeakCheck()
                    .returns("""
                            time\tuuid\thash
                            2021-05-10T23:59:59.150000Z\tXXX\tf9
                            2021-05-11T00:00:00.083000Z\tYYY\tz3
                            2021-05-12T00:00:00.186000Z\tZZZ\tve
                            """);
        });
    }

    @Test
    public void testLatestByAllIndexedGeoHash4c() throws Exception {
        configOverrideUseWithinLatestByOptimisation();

        assertMemoryLeak(() -> {
            createGeoHashTable(4);
            assertQuery("select * from pos where hash within(#f91, #z31w, #vepe) latest on time partition by uuid")
                    .timestamp("time")
                    .sizeMayVary()
                    .noLeakCheck()
                    .returns("""
                            time\tuuid\thash
                            2021-05-10T23:59:59.150000Z\tXXX\tf91t
                            2021-05-11T00:00:00.083000Z\tYYY\tz31w
                            2021-05-12T00:00:00.186000Z\tZZZ\tvepe
                            """);
        });
    }

    @Test
    public void testLatestByAllIndexedGeoHash8c() throws Exception {
        configOverrideUseWithinLatestByOptimisation();

        assertMemoryLeak(() -> {
            createGeoHashTable(8);
            assertQuery("select * from pos where hash within(#f91, #z31w, #vepe7h) latest on time partition by uuid")
                    .timestamp("time")
                    .sizeMayVary()
                    .noLeakCheck()
                    .returns("""
                            time\tuuid\thash
                            2021-05-10T23:59:59.150000Z\tXXX\tf91t48s7
                            2021-05-11T00:00:00.083000Z\tYYY\tz31wzd5w
                            2021-05-12T00:00:00.186000Z\tZZZ\tvepe7h62
                            """);
        });
    }

    @Test
    public void testLatestByAllIndexedGeoHashExcludeLongPrefix() throws Exception {
        configOverrideUseWithinLatestByOptimisation();

        assertMemoryLeak(() -> {
            createGeoHashTable(2);
            try {
                assertQuery("select * from pos where hash within(#f9, #z3, #vepe7h) latest on time partition by uuid")
                        .timestamp("time")
                        .sizeMayVary()
                        .noLeakCheck()
                        .returns("");
            } catch (SqlException ex) {
                TestUtils.assertContains(ex.getFlyweightMessage(), "prefix precision mismatch");
            }
        });
    }

    @Test
    public void testLatestByAllIndexedGeoHashFnNonConst() throws Exception {
        configOverrideUseWithinLatestByOptimisation();

        assertMemoryLeak(() -> {
            execute(
                    "create table x as (" +
                            "select" +
                            " rnd_symbol(113, 4, 4, 2) s," +
                            " timestamp_sequence(500000000000L,100000000L) ts," +
                            " (rnd_double()*360.0 - 180.0) lon, " +
                            " (rnd_double()*180.0 - 90.0) lat, " +
                            " rnd_geohash(40) geo8" +
                            " from long_sequence(1000)" +
                            "), index(s) timestamp (ts) partition by DAY"
            );
            try {
                assertQuery("select * from x where geo8 within(make_geohash(lon, lat, 40), #z3, #vegg) latest on ts partition by s")
                        .timestamp("ts")
                        .sizeMayVary()
                        .noLeakCheck()
                        .returns("time\tuuid\thash\n");
            } catch (SqlException ex) {
                TestUtils.assertContains(ex.getFlyweightMessage(), "GeoHash const function expected");
            }
        });
    }

    @Test
    public void testLatestByAllIndexedGeoHashLiteralExpected() throws Exception {
        configOverrideUseWithinLatestByOptimisation();

        assertMemoryLeak(() -> {
            createGeoHashTable(2);
            try {
                assertQuery("select * from pos where hash within('z3', #z3, #ve) latest on time partition by uuid")
                        .timestamp("time")
                        .sizeMayVary()
                        .noLeakCheck()
                        .returns("""
                                time\tuuid\thash
                                2021-05-10T23:59:59.150000Z\tXXX\tf9
                                2021-05-11T00:00:00.083000Z\tYYY\tz3
                                2021-05-12T00:00:00.186000Z\tZZZ\tve
                                """);
            } catch (SqlException ex) {
                TestUtils.assertContains(ex.getFlyweightMessage(), "GeoHash literal expected");
            }
        });
    }

    @Test
    public void testLatestByAllIndexedGeoHashOutOfRangeFn() throws Exception {
        configOverrideUseWithinLatestByOptimisation();

        assertMemoryLeak(() -> {
            createGeoHashTable(2);
            try {
                assertQuery("select * from pos where hash within(make_geohash(-620.0, 53.4, 10), #z3, #ve) latest on time partition by uuid")
                        .timestamp("time")
                        .sizeMayVary()
                        .noLeakCheck()
                        .returns("""
                                time\tuuid\thash
                                2021-05-10T23:59:59.150000Z\tXXX\tf9
                                2021-05-11T00:00:00.083000Z\tYYY\tz3
                                2021-05-12T00:00:00.186000Z\tZZZ\tve
                                """);
            } catch (SqlException ex) {
                TestUtils.assertContains(ex.getFlyweightMessage(), "longitude must be in [-180.0..180.0] range");
            }
        });
    }

    @Test
    public void testLatestByAllIndexedGeoHashRnd1c() throws Exception {
        configOverrideUseWithinLatestByOptimisation();

        assertMemoryLeak(() -> {
            createRndGeoHashTable();
            assertQuery("select geo1, ts from x where geo1 within(#x, #y, #z) latest on ts partition by s")
                    .timestamp("ts")
                    .sizeMayVary()
                    .noLeakCheck()
                    .returns("""
                            geo1\tts
                            x\t1970-01-17T21:43:20.000000Z
                            x\t1970-01-18T02:38:20.000000Z
                            y\t1970-01-18T03:03:20.000000Z
                            x\t1970-01-18T03:06:40.000000Z
                            y\t1970-01-18T05:53:20.000000Z
                            y\t1970-01-18T07:41:40.000000Z
                            y\t1970-01-18T08:18:20.000000Z
                            z\t1970-01-18T08:35:00.000000Z
                            """);
        });
    }

    @Test
    public void testLatestByAllIndexedGeoHashRnd2c() throws Exception {
        configOverrideUseWithinLatestByOptimisation();

        assertMemoryLeak(() -> {
            createRndGeoHashTable();
            assertQuery("select geo2, ts from x where geo2 within(#x, #y, #z) latest on ts partition by s")
                    .timestamp("ts")
                    .sizeMayVary()
                    .noLeakCheck()
                    .returns("""
                            geo2\tts
                            z7g\t1970-01-17T18:45:00.000000Z
                            xzu\t1970-01-17T21:06:40.000000Z
                            yyg\t1970-01-18T01:36:40.000000Z
                            yds\t1970-01-18T01:56:40.000000Z
                            yjx\t1970-01-18T05:03:20.000000Z
                            ymx\t1970-01-18T05:53:20.000000Z
                            y8x\t1970-01-18T06:45:00.000000Z
                            y25\t1970-01-18T06:48:20.000000Z
                            yvh\t1970-01-18T06:55:00.000000Z
                            y1n\t1970-01-18T07:28:20.000000Z
                            zs4\t1970-01-18T08:03:20.000000Z
                            """);
        });
    }

    @Test
    public void testLatestByAllIndexedGeoHashRnd4c() throws Exception {
        configOverrideUseWithinLatestByOptimisation();

        assertMemoryLeak(() -> {
            createRndGeoHashTable();
            assertQuery("select geo4, ts from x where geo4 within(#x, #y, #z) latest on ts partition by s")
                    .timestamp("ts")
                    .sizeMayVary()
                    .noLeakCheck()
                    .returns("""
                            geo4\tts
                            zd4gu\t1970-01-17T20:06:40.000000Z
                            xwnjg\t1970-01-18T01:36:40.000000Z
                            yv6gp\t1970-01-18T02:48:20.000000Z
                            z4wbx\t1970-01-18T05:51:40.000000Z
                            zejr0\t1970-01-18T06:43:20.000000Z
                            ybsge\t1970-01-18T06:45:00.000000Z
                            zdhfv\t1970-01-18T06:53:20.000000Z
                            z4t7w\t1970-01-18T07:45:00.000000Z
                            xxusm\t1970-01-18T07:55:00.000000Z
                            x1dse\t1970-01-18T08:18:20.000000Z
                            zmt6j\t1970-01-18T08:38:20.000000Z
                            """);
        });
    }

    @Test
    public void testLatestByAllIndexedGeoHashRnd6Bits() throws Exception {
        configOverrideUseWithinLatestByOptimisation();

        assertMemoryLeak(() -> {
            createRndGeoHashBitsTable();
            assertQuery("select bits7, ts from x where bits7 within(##111111) latest on ts partition by s")
                    .timestamp("ts")
                    .sizeMayVary()
                    .noLeakCheck()
                    .returns("""
                            bits7\tts
                            1111111\t1970-01-16T21:43:20.000000Z
                            1111111\t1970-01-18T00:50:00.000000Z
                            1111111\t1970-01-18T00:55:00.000000Z
                            1111110\t1970-01-18T05:11:40.000000Z
                            1111110\t1970-01-18T07:10:00.000000Z
                            1111110\t1970-01-18T08:20:00.000000Z
                            1111111\t1970-01-18T08:28:20.000000Z
                            """);
        });
    }

    @Test
    public void testLatestByAllIndexedGeoHashRnd8c() throws Exception {
        configOverrideUseWithinLatestByOptimisation();

        assertMemoryLeak(() -> {
            createRndGeoHashTable();
            assertQuery("select geo4, ts from x where geo4 within(#xx, #y, #z4) latest on ts partition by s")
                    .timestamp("ts")
                    .sizeMayVary()
                    .noLeakCheck()
                    .returns("""
                            geo4\tts
                            yv6gp\t1970-01-18T02:48:20.000000Z
                            z4wbx\t1970-01-18T05:51:40.000000Z
                            ybsge\t1970-01-18T06:45:00.000000Z
                            z4t7w\t1970-01-18T07:45:00.000000Z
                            xxusm\t1970-01-18T07:55:00.000000Z
                            """);
        });
    }

    @Test
    public void testLatestByAllIndexedGeoHashRndLongBitsMask() throws Exception {
        configOverrideUseWithinLatestByOptimisation();

        assertMemoryLeak(() -> {
            createRndGeoHashBitsTable();
            assertQuery("select * from x where bits7 within(#wt/5) latest on ts partition by s")
                    .timestamp(//(##11100)",
                            "ts")
                    .sizeMayVary()
                    .noLeakCheck()
                    .returns("""
                            i\ts\tts\tbits3\tbits7\tbits9
                            9384\tYFFD\t1970-01-17T15:31:40.000000Z\t101\t1110000\t101111011
                            9397\tMXUK\t1970-01-17T15:53:20.000000Z\t100\t1110001\t110001111
                            """);
        });
    }

    @Test
    public void testLatestByAllIndexedGeoHashRndLongBitsPrefix() throws Exception {
        configOverrideUseWithinLatestByOptimisation();

        assertMemoryLeak(() -> {
            createRndGeoHashBitsTable();
            try {
                assertQuery("select * from x where bits3 within(##111111) latest on ts partition by s")
                        .timestamp("ts")
                        .sizeMayVary()
                        .noLeakCheck()
                        .returns("");
            } catch (SqlException ex) {
                TestUtils.assertContains(ex.getFlyweightMessage(), "prefix precision mismatch");
            }

        });
    }

    @Test
    public void testLatestByAllIndexedGeoHashStrCast() throws Exception {
        configOverrideUseWithinLatestByOptimisation();

        assertMemoryLeak(() -> {
            createGeoHashTable(2);
            assertQuery("select * from pos where hash within(cast('f9' as geohash(2c)), #z3, #ve) latest on time partition by uuid")
                    .timestamp("time")
                    .sizeMayVary()
                    .noLeakCheck()
                    .returns("""
                            time\tuuid\thash
                            2021-05-10T23:59:59.150000Z\tXXX\tf9
                            2021-05-11T00:00:00.083000Z\tYYY\tz3
                            2021-05-12T00:00:00.186000Z\tZZZ\tve
                            """);
        });
    }

    @Test
    public void testLatestByAllIndexedGeoHashTimeRange1c() throws Exception {
        configOverrideUseWithinLatestByOptimisation();

        assertMemoryLeak(() -> {
            createGeoHashTable(1);
            assertQuery("select * from pos where time in '2021-05-11' and hash within (#z, #b) latest on time partition by uuid")
                    .timestamp("time")
                    .sizeMayVary()
                    .noLeakCheck()
                    .returns("""
                            time\tuuid\thash
                            2021-05-11T00:00:00.083000Z\tYYY\tz
                            2021-05-11T00:00:00.111000Z\tddd\tb
                            """);
        });
    }

    @Test
    public void testLatestByAllIndexedGeoHashTimeRange2c() throws Exception {
        configOverrideUseWithinLatestByOptimisation();

        assertMemoryLeak(() -> {
            createGeoHashTable(2);
            assertQuery("select * from pos where time in '2021-05-11' and hash within (#z, #b) latest on time partition by uuid")
                    .timestamp("time")
                    .sizeMayVary()
                    .noLeakCheck()
                    .returns("""
                            time\tuuid\thash
                            2021-05-11T00:00:00.083000Z\tYYY\tz3
                            2021-05-11T00:00:00.111000Z\tddd\tbc
                            """);
        });
    }

    @Test
    public void testLatestByAllIndexedGeoHashTimeRange4c() throws Exception {
        configOverrideUseWithinLatestByOptimisation();

        assertMemoryLeak(() -> {
            createGeoHashTable(4);
            assertQuery("select * from pos where time in '2021-05-11' and hash within (#z, #b) latest on time partition by uuid")
                    .timestamp("time")
                    .sizeMayVary()
                    .noLeakCheck()
                    .returns("""
                            time\tuuid\thash
                            2021-05-11T00:00:00.083000Z\tYYY\tz31w
                            2021-05-11T00:00:00.111000Z\tddd\tbcnk
                            """);
        });
    }

    @Test
    public void testLatestByAllIndexedGeoHashTimeRange8c() throws Exception {
        configOverrideUseWithinLatestByOptimisation();

        assertMemoryLeak(() -> {
            createGeoHashTable(8);
            assertQuery("select * from pos where time in '2021-05-11' and hash within (#z31, #bbx) latest on time partition by uuid")
                    .timestamp("time")
                    .sizeMayVary()
                    .noLeakCheck()
                    .returns("""
                            time\tuuid\thash
                            2021-05-11T00:00:00.083000Z\tYYY\tz31wzd5w
                            """);
        });
    }

    @Test
    public void testLatestByAllIndexedGeoHashWithinColumnNotLiteral() throws Exception {
        configOverrideUseWithinLatestByOptimisation();

        assertMemoryLeak(() -> {
            createGeoHashTable(2);
            try {
                assertQuery("select * from pos where 'hash' within(#f9) latest on time partition by uuid")
                        .timestamp("time")
                        .sizeMayVary()
                        .noLeakCheck()
                        .returns("");
            } catch (SqlException ex) {
                TestUtils.assertContains(ex.getFlyweightMessage(), "unexpected token [");
            }
        });
    }

    @Test
    public void testLatestByAllIndexedGeoHashWithinColumnWrongType() throws Exception {
        configOverrideUseWithinLatestByOptimisation();

        assertMemoryLeak(() -> {
            createGeoHashTable(2);
            try {
                assertQuery("select * from pos where uuid within(#f9) latest on time partition by uuid")
                        .timestamp("time")
                        .sizeMayVary()
                        .noLeakCheck()
                        .returns("");
            } catch (SqlException ex) {
                TestUtils.assertContains(ex.getFlyweightMessage(), "GeoHash column type expected");
            }
        });
    }

    @Test
    public void testLatestByAllIndexedGeoHashWithinEmpty() throws Exception {
        configOverrideUseWithinLatestByOptimisation();

        assertMemoryLeak(() -> {
            createGeoHashTable(2);
            try {
                assertQuery("select * from pos where hash within() latest on time partition by uuid")
                        .timestamp("time")
                        .sizeMayVary()
                        .noLeakCheck()
                        .returns("");
            } catch (SqlException ex) {
                TestUtils.assertContains(ex.getFlyweightMessage(), "too few arguments for 'within'");
            }
        });
    }

    @Test
    public void testLatestByAllIndexedGeoHashWithinNullArg() throws Exception {
        configOverrideUseWithinLatestByOptimisation();

        assertMemoryLeak(() -> {
            createGeoHashTable(2);
            try {
                assertQuery("select * from pos where hash within(#f9, #z3, null) latest on time partition by uuid")
                        .timestamp("time")
                        .sizeMayVary()
                        .noLeakCheck()
                        .returns("");
            } catch (SqlException ex) {
                TestUtils.assertContains(ex.getFlyweightMessage(), "GeoHash value expected");
            }
        });
    }

    @Test
    public void testLatestByAllIndexedGeoHashWithinOr() throws Exception {
        configOverrideUseWithinLatestByOptimisation();

        assertMemoryLeak(() -> {
            createGeoHashTable(2);
            try {
                assertQuery("select * from pos where hash within(#f9) or hash within(#z3) latest on time partition by uuid")
                        .timestamp("time")
                        .sizeMayVary()
                        .noLeakCheck()
                        .returns("");
            } catch (SqlException ex) {
                TestUtils.assertContains(ex.getFlyweightMessage(), "Multiple 'within' expressions not supported");
            }
        });
    }

    @Test
    public void testLatestByAllIndexedGeoHashWithinWrongCast() throws Exception {
        configOverrideUseWithinLatestByOptimisation();

        assertMemoryLeak(() -> {
            createGeoHashTable(2);
            try {
                assertQuery("select * from pos where hash within(cast('f91t' as geohash(4c)), #z3, null) latest on time partition by uuid")
                        .timestamp("time")
                        .sizeMayVary()
                        .noLeakCheck()
                        .returns("");
            } catch (SqlException ex) {
                TestUtils.assertContains(ex.getFlyweightMessage(), "prefix precision mismatch");
            }
        });
    }

    @Test
    public void testLatestByAllIndexedListMultiplePartitions() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table trips(id int, vendor symbol index, ts timestamp) timestamp(ts) partition by DAY");
            // insert three partitions
            execute(
                    "insert into trips select " +
                            "rnd_int(), " +
                            "rnd_symbol('KK','ZZ', 'TT'), " +
                            "timestamp_sequence(0, 100000L) " +
                            "from long_sequence(1000)"
            );

            // cast('1970-01-02' as timestamp) produces incorrect timestamp
            execute(
                    "insert into trips select " +
                            "rnd_int(), " +
                            "rnd_symbol('DD','QQ', 'TT'), " +
                            "timestamp_sequence(to_timestamp('1970-01-02', 'yyyy-MM-dd'), 100000L) " +
                            "from long_sequence(1000)"
            );

            execute(
                    "insert into trips select " +
                            "rnd_int(), " +
                            "rnd_symbol('PP','QQ', 'CC'), " +
                            "timestamp_sequence(to_timestamp('1970-01-03', 'yyyy-MM-dd'), 100000L) " +
                            "from long_sequence(1000)"
            );

            // The multi-value indexed latest-by cursor now emits in ascending designated-timestamp order
            // (LatestByValuesIndexedRecordCursor sorts its result set), so ORDER BY ts is honored and the
            // output is ts-monotonic.
            assertQuery("trips where vendor in ('KK', 'ZZ', 'TT', 'DD', 'PP', 'QQ', 'CC') latest on ts partition by vendor order by ts")
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns("""
                            id\tvendor\tts
                            1878619626\tKK\t1970-01-01T00:01:39.200000Z
                            -1243990650\tZZ\t1970-01-01T00:01:39.900000Z
                            -774731115\tTT\t1970-01-02T00:01:39.800000Z
                            371958898\tDD\t1970-01-02T00:01:39.900000Z
                            1699760758\tPP\t1970-01-03T00:01:39.100000Z
                            -610460127\tQQ\t1970-01-03T00:01:39.500000Z
                            -1808277542\tCC\t1970-01-03T00:01:39.900000Z
                            """);
        });
    }

    @Test
    public void testLatestByAllIndexedMixed() throws Exception {
        configOverrideUseWithinLatestByOptimisation();

        final String expected = """
                a\tk\tb
                78.83065830055033\t1970-01-04T11:20:00.000000Z\tVTJW
                2.6836863013701473\t1970-01-13T17:33:20.000000Z\tHYRX
                9.76683471072458\t1970-01-14T21:20:00.000000Z\tPEHN
                51.85631921367574\t1970-01-19T12:26:40.000000Z\tCPSW
                50.25890936351257\t1970-01-20T16:13:20.000000Z\tRXGZ
                72.604681060764\t1970-01-22T23:46:40.000000Z\t
                """;
        assertQuery("select a,k,b from x latest on k partition by b")
                .ddl("create table x as " +
                        "(" +
                        "select" +
                        " timestamp_sequence(0, 100000000000) k," +
                        " rnd_double(0)*100 a1," +
                        " rnd_double(0)*100 a2," +
                        " rnd_double(0)*100 a3," +
                        " rnd_double(0)*100 a," +
                        " rnd_symbol(5,4,4,1) b" +
                        " from" +
                        " long_sequence(20)" +
                        "), index(b) timestamp(k) partition by DAY")
                .timestamp("k")
                .expectSize()
                .mutateWith("insert into x select * from (" +
                        " select" +
                        " to_timestamp('2019', 'yyyy') t," +
                        " rnd_double(0)*100," +
                        " rnd_double(0)*100," +
                        " rnd_double(0)*100," +
                        " rnd_double(0)*100," +
                        " 'VTJW'" +
                        " from long_sequence(1)" +
                        ") timestamp (t)")
                .returns(expected, """
                        a\tk\tb
                        2.6836863013701473\t1970-01-13T17:33:20.000000Z\tHYRX
                        9.76683471072458\t1970-01-14T21:20:00.000000Z\tPEHN
                        51.85631921367574\t1970-01-19T12:26:40.000000Z\tCPSW
                        50.25890936351257\t1970-01-20T16:13:20.000000Z\tRXGZ
                        72.604681060764\t1970-01-22T23:46:40.000000Z\t
                        6.578761277152223\t2019-01-01T00:00:00.000000Z\tVTJW
                        """);
    }

    @Test
    public void testLatestByAllIndexedMixedColumns() throws Exception {
        configOverrideUseWithinLatestByOptimisation();

        final String expected = """
                k\ta
                1970-01-03T07:33:20.000000Z\t23.90529010846525
                1970-01-11T10:00:00.000000Z\t12.026122412833129
                1970-01-12T13:46:40.000000Z\t48.820511018586934
                1970-01-18T08:40:00.000000Z\t49.00510449885239
                1970-01-22T23:46:40.000000Z\t40.455469747939254
                """;
        assertQuery("select k,a from x latest on k partition by b")
                .ddl("create table x as " +
                        "(" +
                        "select" +
                        " rnd_double(0)*100 a," +
                        " rnd_symbol(5,4,4,1) b," +
                        " timestamp_sequence(0, 100000000000) k" +
                        " from" +
                        " long_sequence(20)" +
                        "), index(b) timestamp(k) partition by DAY")
                .timestamp("k")
                .expectSize()
                .mutateWith("insert into x select * from (" +
                        " select" +
                        " rnd_double(0)*100," +
                        " 'VTJW'," +
                        " to_timestamp('2019', 'yyyy') t" +
                        " from long_sequence(1)" +
                        ") timestamp (t)")
                .returns(expected, """
                        k\ta
                        1970-01-03T07:33:20.000000Z\t23.90529010846525
                        1970-01-11T10:00:00.000000Z\t12.026122412833129
                        1970-01-18T08:40:00.000000Z\t49.00510449885239
                        1970-01-22T23:46:40.000000Z\t40.455469747939254
                        2019-01-01T00:00:00.000000Z\t56.594291398612405
                        """);
    }

    @Test
    public void testLatestByAllIndexedMultiplePartitions() throws Exception {
        configOverrideUseWithinLatestByOptimisation();

        assertMemoryLeak(
                () -> {
                    execute("create table trips(id int, vendor symbol index, ts timestamp) timestamp(ts) partition by DAY");
                    // insert three partitions
                    execute(
                            "insert into trips select " +
                                    "rnd_int(), " +
                                    "rnd_symbol('KK','ZZ', 'TT'), " +
                                    "timestamp_sequence(0, 100000L) " +
                                    "from long_sequence(1000)"
                    );

                    // cast('1970-01-02' as timestamp) produces incorrect timestamp
                    execute(
                            "insert into trips select " +
                                    "rnd_int(), " +
                                    "rnd_symbol('DD','QQ', 'TT'), " +
                                    "timestamp_sequence(to_timestamp('1970-01-02', 'yyyy-MM-dd'), 100000L) " +
                                    "from long_sequence(1000)"
                    );

                    execute(
                            "insert into trips select " +
                                    "rnd_int(), " +
                                    "rnd_symbol('PP','QQ', 'CC'), " +
                                    "timestamp_sequence(to_timestamp('1970-01-03', 'yyyy-MM-dd'), 100000L) " +
                                    "from long_sequence(1000)"
                    );

                    assertQuery("trips latest on ts partition by vendor order by ts")
                            .noLeakCheck()
                            .expectSize()
                            .timestamp("ts")
                            .returns("""
                                    id\tvendor\tts
                                    1878619626\tKK\t1970-01-01T00:01:39.200000Z
                                    -1243990650\tZZ\t1970-01-01T00:01:39.900000Z
                                    -774731115\tTT\t1970-01-02T00:01:39.800000Z
                                    371958898\tDD\t1970-01-02T00:01:39.900000Z
                                    1699760758\tPP\t1970-01-03T00:01:39.100000Z
                                    -610460127\tQQ\t1970-01-03T00:01:39.500000Z
                                    -1808277542\tCC\t1970-01-03T00:01:39.900000Z
                                    """);
                }
        );
    }

    @Test
    public void testLatestByAllMixed() throws Exception {
        assertQuery("select b,k,a from x latest on k partition by b")
                .ddl("create table x as " +
                        "(" +
                        "select" +
                        " timestamp_sequence(0, 100000000000) k," +
                        " rnd_double(0)*100 a1," +
                        " rnd_double(0)*100 a2," +
                        " rnd_double(0)*100 a3," +
                        " rnd_double(0)*100 a," +
                        " rnd_symbol(5,4,4,1) b" +
                        " from long_sequence(20)" +
                        ") timestamp(k) partition by DAY")
                .timestamp("k")
                .expectSize()
                .mutateWith("insert into x select * from (" +
                        " select" +
                        " to_timestamp('2019', 'yyyy') t," +
                        " rnd_double(0)*100," +
                        " rnd_double(0)*100," +
                        " rnd_double(0)*100," +
                        " rnd_double(0)*100," +
                        " 'VTJW'" +
                        " from long_sequence(1)" +
                        ") timestamp (t)")
                .returns("""
                        b\tk\ta
                        VTJW\t1970-01-04T11:20:00.000000Z\t78.83065830055033
                        HYRX\t1970-01-13T17:33:20.000000Z\t2.6836863013701473
                        PEHN\t1970-01-14T21:20:00.000000Z\t9.76683471072458
                        CPSW\t1970-01-19T12:26:40.000000Z\t51.85631921367574
                        RXGZ\t1970-01-20T16:13:20.000000Z\t50.25890936351257
                        \t1970-01-22T23:46:40.000000Z\t72.604681060764
                        """, """
                        b\tk\ta
                        HYRX\t1970-01-13T17:33:20.000000Z\t2.6836863013701473
                        PEHN\t1970-01-14T21:20:00.000000Z\t9.76683471072458
                        CPSW\t1970-01-19T12:26:40.000000Z\t51.85631921367574
                        RXGZ\t1970-01-20T16:13:20.000000Z\t50.25890936351257
                        \t1970-01-22T23:46:40.000000Z\t72.604681060764
                        VTJW\t2019-01-01T00:00:00.000000Z\t6.578761277152223
                        """);
    }

    @Test
    public void testLatestByAllMultiplePartitions() throws Exception {
        assertMemoryLeak(
                () -> {
                    execute("create table trips(id int, vendor symbol, ts timestamp) timestamp(ts) partition by DAY");
                    // insert three partitions
                    execute(
                            "insert into trips select " +
                                    "rnd_int(), " +
                                    "rnd_symbol('KK','ZZ', 'TT'), " +
                                    "timestamp_sequence(0, 100000L) " +
                                    "from long_sequence(1000)"
                    );

                    // cast('1970-01-02' as timestamp) produces incorrect timestamp
                    execute(
                            "insert into trips select " +
                                    "rnd_int(), " +
                                    "rnd_symbol('DD','QQ', 'TT'), " +
                                    "timestamp_sequence(to_timestamp('1970-01-02', 'yyyy-MM-dd'), 100000L) " +
                                    "from long_sequence(1000)"
                    );

                    execute(
                            "insert into trips select " +
                                    "rnd_int(), " +
                                    "rnd_symbol('PP','QQ', 'CC'), " +
                                    "timestamp_sequence(to_timestamp('1970-01-03', 'yyyy-MM-dd'), 100000L) " +
                                    "from long_sequence(1000)"
                    );

                    assertQuery("trips latest on ts partition by vendor order by ts")
                            .noLeakCheck()
                            .expectSize()
                            .timestamp("ts")
                            .returns("""
                                    id\tvendor\tts
                                    1878619626\tKK\t1970-01-01T00:01:39.200000Z
                                    -1243990650\tZZ\t1970-01-01T00:01:39.900000Z
                                    -774731115\tTT\t1970-01-02T00:01:39.800000Z
                                    371958898\tDD\t1970-01-02T00:01:39.900000Z
                                    1699760758\tPP\t1970-01-03T00:01:39.100000Z
                                    -610460127\tQQ\t1970-01-03T00:01:39.500000Z
                                    -1808277542\tCC\t1970-01-03T00:01:39.900000Z
                                    """);
                }
        );
    }

    @Test
    public void testLatestByAllNewSymFilter() throws Exception {
        final String expected = """
                a\tb\tk
                97.71103146051203\tHYRX\t1970-01-07T22:40:00.000000Z
                48.820511018586934\tVTJW\t1970-01-12T13:46:40.000000Z
                49.00510449885239\tPEHN\t1970-01-18T08:40:00.000000Z
                40.455469747939254\t\t1970-01-22T23:46:40.000000Z
                """;
        assertQuery("select * from x where a > 40 latest on k partition by b")
                .ddl("create table x as " +
                        "(" +
                        "select" +
                        " rnd_double(0)*100 a," +
                        " rnd_symbol(5,4,4,1) b," +
                        " timestamp_sequence(0, 100000000000) k" +
                        " from" +
                        " long_sequence(20)" +
                        ") timestamp(k) partition by DAY")
                .timestamp("k")
                .expectSize()
                .mutateWith("insert into x select * from (" +
                        " select" +
                        " rnd_double(0)*100," +
                        " 'CCKS'," +
                        " to_timestamp('2019', 'yyyy') t" +
                        " from long_sequence(1)" +
                        ") timestamp (t)")
                .returns(expected, expected +
                        "56.594291398612405\tCCKS\t2019-01-01T00:00:00.000000Z\n");
    }

    @Test
    public void testLatestByAllValueIndexedColumn() throws Exception {
        assertMemoryLeak(() -> {
            execute("""
                    create table balances(
                    cust_id SYMBOL index,
                    balance_ccy SYMBOL,
                    balance DOUBLE,
                    timestamp TIMESTAMP
                    )
                    timestamp(timestamp)""");

            execute("insert into balances values ('c1', 'USD', 1500, '2021-09-14T17:35:01.000000Z')");
            execute("insert into balances values ('c1', 'USD', 900.75, '2021-09-14T17:35:02.000000Z')");
            execute("insert into balances values ('c1', 'EUR', 880.2, '2021-09-14T17:35:03.000000Z')");
            execute("insert into balances values ('c1', 'EUR', 782, '2021-09-14T17:35:04.000000Z')");
            execute("insert into balances values ('c2', 'USD', 900, '2021-09-14T17:35:05.000000Z')");
            execute("insert into balances values ('c2', 'USD', 190.75, '2021-09-14T17:35:06.000000Z')");
            execute("insert into balances values ('c2', 'EUR', 890.2, '2021-09-14T17:35:07.000000Z')");
            execute("insert into balances values ('c2', 'EUR', 1000, '2021-09-14T17:35:08.000000Z')");

            assertQuery("""
                    SELECT * FROM balances\s
                    WHERE cust_id = 'c1' and balance_ccy='EUR'\s
                    LATEST ON timestamp PARTITION BY cust_id, balance_ccy""")
                    .noLeakCheck()
                    .timestamp("timestamp")
                    .expectSize()
                    .returns("""
                            cust_id\tbalance_ccy\tbalance\ttimestamp
                            c1\tEUR\t782.0\t2021-09-14T17:35:04.000000Z
                            """);
        });
    }

    @Test
    public void testLatestByDeprecated() throws Exception {
        assertQuery("select * from x latest by b")
                .ddl("create table x as " +
                        "(" +
                        "select " +
                        " rnd_double(0)*100 a," +
                        " rnd_str('ABC','HNR') b," +
                        " timestamp_sequence(0, 100000000000) k" +
                        " from" +
                        " long_sequence(5)" +
                        ") timestamp(k) partition by DAY")
                .timestamp("k")
                .sizeMayVary()
                .mutateWith("insert into x select * from (" +
                        "select" +
                        " rnd_double(0)*100," +
                        " 'HNR'," +
                        " to_timestamp('1971', 'yyyy') t" +
                        " from long_sequence(1)" +
                        ") timestamp(t)")
                .returns("""
                        a\tb\tk
                        28.45577791213847\tHNR\t1970-01-02T03:46:40.000000Z
                        88.99286912289664\tABC\t1970-01-05T15:06:40.000000Z
                        """, """
                        a\tb\tk
                        88.99286912289664\tABC\t1970-01-05T15:06:40.000000Z
                        11.427984775756228\tHNR\t1971-01-01T00:00:00.000000Z
                        """);
    }

    @Test
    public void testLatestByDeprecatedFiltered() throws Exception {
        assertQuery("select * from x latest by b where b = 'HNR'")
                .ddl("create table x as " +
                        "(" +
                        "select " +
                        " rnd_double(0)*100 a," +
                        " rnd_str(2,4,4) b," +
                        " timestamp_sequence(0, 100000000000) k" +
                        " from" +
                        " long_sequence(20)" +
                        ") timestamp(k) partition by DAY")
                .timestamp("k")
                .sizeMayVary()
                .mutateWith("insert into x select * from (" +
                        "select" +
                        " rnd_double(0)*100," +
                        " 'HNR'," +
                        " to_timestamp('1971', 'yyyy') t" +
                        " from long_sequence(1)" +
                        ") timestamp(t)")
                .returns("""
                        a\tb\tk
                        65.08594025855301\tHNR\t1970-01-02T03:46:40.000000Z
                        """, """
                        a\tb\tk
                        34.56897991538844\tHNR\t1971-01-01T00:00:00.000000Z
                        """);
    }

    @Test
    public void testLatestByFailsOnNonDesignatedTimestamp() throws Exception {
        assertQuery("tab latest on ts partition by id")
                .ddl("create table tab(" +
                        "    id symbol, " +
                        "    name symbol, " +
                        "    value double, " +
                        "    ts timestamp" +
                        ")")
                .fails(14, "latest by over a table requires designated TIMESTAMP");
    }

    @Test
    public void testLatestByFilteredBySymbolInAllIndexed() throws Exception {
        testLatestByFilteredBySymbolIn("""
                create table x (
                  ts timestamp,
                  node symbol index,
                  metric symbol index,
                  value long)\s
                  timestamp(ts) partition by day""");
    }

    @Test
    public void testLatestByFilteredBySymbolInNoIndexes() throws Exception {
        testLatestByFilteredBySymbolIn("""
                create table x (
                  ts timestamp,
                  node symbol,
                  metric symbol,
                  value long)\s
                  timestamp(ts) partition by day""");
    }

    @Test
    public void testLatestByFilteredSymbolInPartiallyIndexed1() throws Exception {
        testLatestByFilteredBySymbolIn("""
                create table x (
                  ts timestamp,
                  node symbol index,
                  metric symbol,
                  value long)\s
                  timestamp(ts) partition by day""");
    }

    @Test
    public void testLatestByFilteredSymbolInPartiallyIndexed2() throws Exception {
        testLatestByFilteredBySymbolIn("""
                create table x (
                  ts timestamp,
                  node symbol,
                  metric symbol index,
                  value long)\s
                  timestamp(ts) partition by day""");
    }

    @Test
    public void testLatestByIOFailure() throws Exception {
        assertMemoryLeak(() -> {
            FilesFacade ff = new TestFilesFacadeImpl() {
                @Override
                public long openRO(LPSZ name) {
                    if (Utf8s.endsWithAscii(name, "b.d")) {
                        return -1;
                    }
                    return super.openRO(name);
                }
            };
            CairoConfiguration configuration = new DefaultTestCairoConfiguration(root) {
                @Override
                public @NotNull FilesFacade getFilesFacade() {
                    return ff;
                }
            };

            try (
                    CairoEngine engine = new CairoEngine(configuration);
                    SqlCompiler compiler = engine.getSqlCompiler();
                    SqlExecutionContext sqlExecutionContext = TestUtils.createSqlExecutionCtx(engine)
            ) {
                try {
                    execute(
                            compiler,
                            "create table x as " +
                                    "(" +
                                    "select rnd_double(0)*100 a, rnd_symbol(5,4,4,1) b, timestamp_sequence(0, 100000000000) k from" +
                                    " long_sequence(200)" +
                                    ") timestamp(k) partition by DAY",
                            sqlExecutionContext
                    );

                    refreshTablesInBaseEngine();
                    // Reading the b.d column file fails the openRO, so the cursor throws mid-iteration;
                    // failsWith compiles via this engine's compiler and iterates, expecting that throw.
                    assertQuery("select * from x where b = 'PEHN' and a < 22 latest on k partition by b")
                            .withCompiler(compiler)
                            .withContext(sqlExecutionContext)
                            .noLeakCheck()
                            .failsWith("could not open");
                    Assert.assertEquals(0, engine.getBusyReaderCount());
                    Assert.assertEquals(0, engine.getBusyWriterCount());
                } finally {
                    engine.clear();
                }
            }
        });
    }

    @Test
    public void testLatestByIndexedKeyValueWithFilterAndIndexedBindVariable() throws Exception {
        bindVariableService.clear();
        bindVariableService.setStr(0, "HYRX");
        testLatestByKeyValueWithBindVariable("select * from x where b = $1 and a != 0 latest on k partition by b", true);
    }

    @Test
    public void testLatestByIndexedKeyValueWithFilterAndNamedBindVariable() throws Exception {
        bindVariableService.clear();
        bindVariableService.setStr("b", "HYRX");
        testLatestByKeyValueWithBindVariable("select * from x where b = :b latest on k partition by b", true);
    }

    @Test
    public void testLatestByIndexedKeyValueWithIndexedBindVariable() throws Exception {
        bindVariableService.clear();
        bindVariableService.setStr(0, "HYRX");
        testLatestByKeyValueWithBindVariable("select * from x where b = $1 latest on k partition by b", true);
    }

    @Test
    public void testLatestByIndexedKeyValueWithNamedBindVariable() throws Exception {
        bindVariableService.clear();
        bindVariableService.setStr("b", "HYRX");
        testLatestByKeyValueWithBindVariable("select * from x where b = :b latest on k partition by b", true);
    }

    @Test
    public void testLatestByIndexedKeyValuesWithIndexedBindVariable() throws Exception {
        bindVariableService.clear();
        bindVariableService.setStr(0, "HYRX");
        bindVariableService.setStr(1, "VTJW");
        testLatestByKeyValuesWithBindVariable("select * from x where b in ($1,$2) latest on k partition by b", true);
    }

    @Test
    public void testLatestByIndexedKeyValuesWithNamedBindVariable() throws Exception {
        bindVariableService.clear();
        bindVariableService.setStr("b1", "HYRX");
        bindVariableService.setStr("b2", "VTJW");
        testLatestByKeyValuesWithBindVariable("select * from x where b in (:b1,:b2) latest on k partition by b", true);
    }

    @Test
    public void testLatestByKeyValue() throws Exception {
        // no index
        assertQuery("select * from x where b = 'RXGZ' latest on k partition by b")
                .ddl("create table x as " +
                        "(" +
                        "select " +
                        " rnd_double(0)*100 a," +
                        " rnd_symbol(5,4,4,1) b," +
                        " timestamp_sequence(0, 100000000000) k" +
                        " from" +
                        " long_sequence(20)" +
                        ") timestamp(k) partition by DAY")
                .timestamp("k")
                .mutateWith("insert into x select * from (" +
                        "select" +
                        " rnd_double(0)*100," +
                        " 'RXGZ'," +
                        " to_timestamp('1971', 'yyyy') t" +
                        " from long_sequence(1)" +
                        ") timestamp(t)")
                .returns("""
                        a\tb\tk
                        23.90529010846525\tRXGZ\t1970-01-03T07:33:20.000000Z
                        """, """
                        a\tb\tk
                        56.594291398612405\tRXGZ\t1971-01-01T00:00:00.000000Z
                        """);
    }

    @Test
    public void testLatestByKeyValueColumnDereference() throws Exception {
        // no index
        assertQuery("select k,a,b from x where b = 'RXGZ' latest on k partition by b")
                .ddl("create table x as " +
                        "(" +
                        "select " +
                        " rnd_double(0)*100 a," +
                        " rnd_symbol(5,4,4,1) b," +
                        " timestamp_sequence(0, 100000000000) k" +
                        " from" +
                        " long_sequence(20)" +
                        ") timestamp(k) partition by DAY")
                .timestamp("k")
                .mutateWith("insert into x select * from (" +
                        "select" +
                        " rnd_double(0)*100," +
                        " 'RXGZ'," +
                        " to_timestamp('1971', 'yyyy') t" +
                        " from long_sequence(1)" +
                        ") timestamp(t)")
                .returns("""
                        k\ta\tb
                        1970-01-03T07:33:20.000000Z\t23.90529010846525\tRXGZ
                        """, """
                        k\ta\tb
                        1971-01-01T00:00:00.000000Z\t56.594291398612405\tRXGZ
                        """);
    }

    @Test
    public void testLatestByKeyValueFiltered() throws Exception {
        TestMatchFunctionFactory.clear();
        assertMemoryLeak(() -> {
            assertQuery("select * from x where b = 'PEHN' and a < 22 and test_match() latest on k partition by b")
                    .ddl("create table x as " +
                            "(" +
                            "select" +
                            " rnd_double(0)*100 a," +
                            " rnd_symbol(5,4,4,1) b," +
                            " timestamp_sequence(0, 100000000000) k" +
                            " from long_sequence(200)" +
                            ") timestamp(k) partition by DAY")
                    .timestamp("k")
                    .mutateWith("insert into x select * from (" +
                            "select" +
                            " 11.3," +
                            " 'PEHN'," +
                            " to_timestamp('1971', 'yyyy') t" +
                            " from long_sequence(1)" +
                            ") timestamp(t)")
                    .returns("""
                            a\tb\tk
                            5.942010834028011\tPEHN\t1970-08-03T02:53:20.000000Z
                            """, """
                            a\tb\tk
                            11.3\tPEHN\t1971-01-01T00:00:00.000000Z
                            """);
            // this is good
            Assert.assertTrue(TestMatchFunctionFactory.assertAPI(sqlExecutionContext));
        });
    }

    @Test
    public void testLatestByKeyValueFilteredEmpty() throws Exception {
        TestMatchFunctionFactory.clear();
        assertMemoryLeak(() -> {
            assertQuery("select * from x where b = 'PEHN' and a < 22 and 1 = 2 and test_match() latest on k partition by b")
                    .ddl("create table x as " +
                            "(" +
                            "select" +
                            " rnd_double(0)*100 a," +
                            " rnd_symbol(5,4,4,1) b," +
                            " timestamp_sequence(0, 100000000000) k" +
                            " from long_sequence(200)" +
                            ") timestamp(k) partition by DAY")
                    .timestamp("k")
                    .expectSize()
                    .noLeakCheck()
                    .returns("a\tb\tk\n");
            // 1 = 2 folds the conjunction at bind time without instantiating test_match()
            Assert.assertEquals(0, TestMatchFunctionFactory.getOpenCounter());
            Assert.assertEquals(0, TestMatchFunctionFactory.getCloseCount());
        });
    }

    @Test
    public void testLatestByKeyValueIndexed() throws Exception {
        assertQuery("select * from x where b = 'RXGZ' latest on k partition by b")
                .ddl("create table x as " +
                        "(" +
                        "select" +
                        " rnd_double(0)*100 a," +
                        " rnd_symbol(5,4,4,1) b," +
                        " timestamp_sequence(0, 100000000000) k" +
                        " from long_sequence(20)" +
                        "), index(b) timestamp(k) partition by DAY")
                .timestamp("k")
                .mutateWith("insert into x select * from (" +
                        "select" +
                        " rnd_double(0)*100," +
                        " 'RXGZ'," +
                        " to_timestamp('1971', 'yyyy') t" +
                        " from long_sequence(1)" +
                        ") timestamp(t)")
                .returns("""
                        a\tb\tk
                        23.90529010846525\tRXGZ\t1970-01-03T07:33:20.000000Z
                        """, """
                        a\tb\tk
                        56.594291398612405\tRXGZ\t1971-01-01T00:00:00.000000Z
                        """);
    }

    @Test
    public void testLatestByKeyValueIndexedFiltered() throws Exception {
        TestMatchFunctionFactory.clear();
        assertMemoryLeak(() -> {
            assertQuery("select * from x where b = 'PEHN' and a < 22 and test_match() latest on k partition by b")
                    .ddl("create table x as " +
                            "(" +
                            "select" +
                            " rnd_double(0)*100 a," +
                            " rnd_symbol(5,4,4,1) b," +
                            " timestamp_sequence(0, 100000000000) k" +
                            " from long_sequence(200)" +
                            "), index(b) timestamp(k) partition by DAY")
                    .timestamp("k")
                    .noLeakCheck()
                    .mutateWith("insert into x select * from (" +
                            "select" +
                            " 11.3," +
                            " 'PEHN'," +
                            " to_timestamp('1971', 'yyyy') t" +
                            " from long_sequence(1)" +
                            ") timestamp(t)")
                    .returns("""
                            a\tb\tk
                            5.942010834028011\tPEHN\t1970-08-03T02:53:20.000000Z
                            """, """
                            a\tb\tk
                            11.3\tPEHN\t1971-01-01T00:00:00.000000Z
                            """);
            Assert.assertTrue(TestMatchFunctionFactory.assertAPI(sqlExecutionContext));
        });
    }

    @Test
    public void testLatestByKeyValueInterval() throws Exception {
        assertQuery("select * from x where b = 'PEHN' and k IN '1970-01-06T18:53:20;11d' latest on k partition by b")
                .ddl("create table x as " +
                        "(" +
                        "select" +
                        " rnd_double(0)*100 a," +
                        " rnd_symbol(5,4,4,1) b," +
                        " timestamp_sequence(0, 100000000000) k" +
                        " from" +
                        " long_sequence(20)" +
                        "), index(b) timestamp(k) partition by DAY")
                .timestamp("k")
                .returns("""
                        a\tb\tk
                        84.45258177211063\tPEHN\t1970-01-16T01:06:40.000000Z
                        """);
    }

    @Test
    public void testLatestByKeyValues() throws Exception {
        // no index
        assertQuery("select * from x where b in ('RXGZ','HYRX') latest on k partition by b")
                .ddl("create table x as " +
                        "(" +
                        "select" +
                        " rnd_double(0)*100 a," +
                        " rnd_symbol(5,4,4,1) b," +
                        " timestamp_sequence(0, 100000000000) k" +
                        " from" +
                        " long_sequence(20)" +
                        ") timestamp(k) partition by DAY")
                .timestamp("k")
                .expectSize()
                .mutateWith("insert into x select * from (" +
                        "select" +
                        " rnd_double(0)*100," +
                        " 'RXGZ'," +
                        " to_timestamp('1971', 'yyyy') t" +
                        " from long_sequence(1)" +
                        ") timestamp(t)")
                .returns("""
                        a\tb\tk
                        23.90529010846525\tRXGZ\t1970-01-03T07:33:20.000000Z
                        12.026122412833129\tHYRX\t1970-01-11T10:00:00.000000Z
                        """, """
                        a\tb\tk
                        12.026122412833129\tHYRX\t1970-01-11T10:00:00.000000Z
                        56.594291398612405\tRXGZ\t1971-01-01T00:00:00.000000Z
                        """);
    }

    @Test
    public void testLatestByKeyValuesFiltered() throws Exception {
        TestMatchFunctionFactory.clear();
        assertMemoryLeak(() -> {
            // no index
            assertQuery("select * from x where b in ('RXGZ','HYRX', null) and a > 12 and a < 50 and test_match() latest on k partition by b")
                    .ddl("create table x as " +
                            "(" +
                            "select" +
                            " rnd_double(0)*100 a," +
                            " rnd_symbol(5,4,4,1) b," +
                            " timestamp_sequence(0, 100000000000) k" +
                            " from" +
                            " long_sequence(20)" +
                            ") timestamp(k) partition by DAY")
                    .timestamp("k")
                    .expectSize()
                    .noLeakCheck()
                    .mutateWith("insert into x select * from (" +
                            "select" +
                            " rnd_double(0)*100," +
                            " 'RXGZ'," +
                            " to_timestamp('1971', 'yyyy') t" +
                            " from long_sequence(5)" +
                            ") timestamp(t)")
                    .returns("""
                            a\tb\tk
                            23.90529010846525\tRXGZ\t1970-01-03T07:33:20.000000Z
                            12.026122412833129\tHYRX\t1970-01-11T10:00:00.000000Z
                            40.455469747939254\t\t1970-01-22T23:46:40.000000Z
                            """, """
                            a\tb\tk
                            12.026122412833129\tHYRX\t1970-01-11T10:00:00.000000Z
                            40.455469747939254\t\t1970-01-22T23:46:40.000000Z
                            12.105630273556178\tRXGZ\t1971-01-01T00:00:00.000000Z
                            """);
            Assert.assertTrue(TestMatchFunctionFactory.assertAPI(sqlExecutionContext));
        });
    }

    @Test
    public void testLatestByKeyValuesIndexed() throws Exception {
        assertQuery("select * from x where b in ('RXGZ','HYRX') latest on k partition by b")
                .ddl("create table x as " +
                        "(" +
                        "select" +
                        " rnd_double(0)*100 a," +
                        " rnd_symbol(5,4,4,1) b," +
                        " timestamp_sequence(0, 100000000000) k" +
                        " from" +
                        " long_sequence(20)" +
                        "), index(b) timestamp(k) partition by DAY")
                .timestamp("k")
                .expectSize()
                .mutateWith("insert into x select * from (" +
                        "select" +
                        " rnd_double(0)*100," +
                        " 'RXGZ'," +
                        " to_timestamp('1971', 'yyyy') t" +
                        " from long_sequence(1)" +
                        ") timestamp(t)")
                .returns("""
                        a\tb\tk
                        23.90529010846525\tRXGZ\t1970-01-03T07:33:20.000000Z
                        12.026122412833129\tHYRX\t1970-01-11T10:00:00.000000Z
                        """, """
                        a\tb\tk
                        12.026122412833129\tHYRX\t1970-01-11T10:00:00.000000Z
                        56.594291398612405\tRXGZ\t1971-01-01T00:00:00.000000Z
                        """);
    }

    @Test
    public void testLatestByKeyValuesIndexedFiltered() throws Exception {
        TestMatchFunctionFactory.clear();
        assertMemoryLeak(() -> {
            assertQuery("select * from x where b in ('RXGZ','HYRX') and a > 20 and test_match() latest on k partition by b")
                    .ddl("create table x as " +
                            "(" +
                            "select" +
                            " rnd_double(0)*100 a," +
                            " rnd_symbol(5,4,4,1) b," +
                            " timestamp_sequence(0, 100000000000) k" +
                            " from" +
                            " long_sequence(20)" +
                            "), index(b) timestamp(k) partition by DAY")
                    .timestamp("k")
                    .expectSize()
                    .noLeakCheck()
                    .mutateWith("insert into x select * from (" +
                            "select" +
                            " rnd_double(0)*100," +
                            " 'RXGZ'," +
                            " to_timestamp('1971', 'yyyy') t" +
                            " from long_sequence(1)" +
                            ") timestamp(t)")
                    .returns("""
                            a\tb\tk
                            23.90529010846525\tRXGZ\t1970-01-03T07:33:20.000000Z
                            97.71103146051203\tHYRX\t1970-01-07T22:40:00.000000Z
                            """, """
                            a\tb\tk
                            97.71103146051203\tHYRX\t1970-01-07T22:40:00.000000Z
                            56.594291398612405\tRXGZ\t1971-01-01T00:00:00.000000Z
                            """);
            // this is good
            Assert.assertTrue(TestMatchFunctionFactory.assertAPI(sqlExecutionContext));
        });
    }

    @Test
    public void testLatestByMissingKeyValue() throws Exception {
        assertQuery("select * from x where b in ('XYZ') latest on k partition by b")
                .ddl("create table x as " +
                        "(" +
                        "select" +
                        " rnd_double(0)*100 a," +
                        " rnd_symbol(5,4,4,1) b," +
                        " timestamp_sequence(0, 100000000000) k" +
                        " from" +
                        " long_sequence(20)" +
                        ") timestamp(k) partition by DAY")
                .timestamp("k")
                .mutateWith("insert into x select * from (" +
                        "select" +
                        " rnd_double(0)*100," +
                        " 'XYZ'," +
                        " to_timestamp('1971', 'yyyy') t" +
                        " from long_sequence(3)" +
                        ") timestamp(t)")
                .returns(null, """
                        a\tb\tk
                        72.30015763133606\tXYZ\t1971-01-01T00:00:00.000000Z
                        """);
    }

    @Test
    public void testLatestByMissingKeyValueFiltered() throws Exception {
        TestMatchFunctionFactory.clear();
        assertMemoryLeak(() -> {
            assertQuery("select * from x where b in ('XYZ') and a < 60 and test_match() latest on k partition by b")
                    .ddl("create table x as " +
                            "(" +
                            "select" +
                            " rnd_double(0)*100 a," +
                            " rnd_symbol(5,4,4,1) b," +
                            " timestamp_sequence(0, 100000000000) k" +
                            " from" +
                            " long_sequence(20)" +
                            ") timestamp(k) partition by DAY")
                    .timestamp("k")
                    .noLeakCheck()
                    .mutateWith("insert into x select * from (" +
                            "select" +
                            " rnd_double(0)*100," +
                            " 'XYZ'," +
                            " to_timestamp('1971', 'yyyy') t" +
                            " from long_sequence(3)" +
                            ") timestamp(t)")
                    .returns(null, """
                            a\tb\tk
                            56.594291398612405\tXYZ\t1971-01-01T00:00:00.000000Z
                            """);
            // this is good
            Assert.assertTrue(TestMatchFunctionFactory.assertAPI(sqlExecutionContext));
        });
    }

    @Test
    public void testLatestByMissingKeyValueIndexed() throws Exception {
        assertQuery("select * from x where b in ('XYZ') latest on k partition by b")
                .ddl("create table x as " +
                        "(" +
                        "select" +
                        " rnd_double(0)*100 a," +
                        " rnd_symbol(5,4,4,1) b," +
                        " timestamp_sequence(0, 100000000000) k" +
                        " from" +
                        " long_sequence(20)" +
                        "), index(b) timestamp(k) partition by DAY")
                .timestamp("k")
                .mutateWith("insert into x select * from (" +
                        "select" +
                        " rnd_double(0)*100," +
                        " rnd_symbol('XYZ', 'PEHN', 'ZZNK')," +
                        " timestamp_sequence(to_timestamp('1971', 'yyyy'), 100000000000) t" +
                        " from long_sequence(10)" +
                        ") timestamp(t)")
                .returns(null, """
                        a\tb\tk
                        81.64182592467493\tXYZ\t1971-01-05T15:06:40.000000Z
                        """);
    }

    @Test
    public void testLatestByMissingKeyValueIndexedColumnDereference() throws Exception {
        assertQuery("select b,k,a from x where b in ('XYZ') latest on k partition by b")
                .ddl("create table x as " +
                        "(" +
                        "select" +
                        " rnd_double(0)*100 a," +
                        " rnd_symbol(5,4,4,1) b," +
                        " timestamp_sequence(0, 100000000000) k" +
                        " from" +
                        " long_sequence(20)" +
                        "), index(b) timestamp(k) partition by DAY")
                .timestamp("k")
                .mutateWith("insert into x select * from (" +
                        "select" +
                        " rnd_double(0)*100," +
                        " rnd_symbol('XYZ', 'PEHN', 'ZZNK')," +
                        " timestamp_sequence(to_timestamp('1971', 'yyyy'), 100000000000) t" +
                        " from long_sequence(10)" +
                        ") timestamp(t)")
                .returns(null, """
                        b\tk\ta
                        XYZ\t1971-01-05T15:06:40.000000Z\t81.64182592467493
                        """);
    }

    @Test
    public void testLatestByMissingKeyValueIndexedFiltered() throws Exception {
        TestMatchFunctionFactory.clear();
        assertMemoryLeak(() -> {
            assertQuery("select * from x where b in ('XYZ') and a < 60 and test_match() latest on k partition by b")
                    .ddl("create table x as " +
                            "(" +
                            "select" +
                            " rnd_double(0)*100 a," +
                            " rnd_symbol(5,4,4,1) b," +
                            " timestamp_sequence(0, 100000000000) k" +
                            " from" +
                            " long_sequence(20)" +
                            "), index(b) timestamp(k) partition by DAY")
                    .timestamp("k")
                    .noLeakCheck()
                    .mutateWith("insert into x select * from (" +
                            "select" +
                            " rnd_double(0)*100," +
                            " 'XYZ'," +
                            " to_timestamp('1971', 'yyyy') t" +
                            " from long_sequence(3)" +
                            ") timestamp(t)")
                    .returns(null, """
                            a\tb\tk
                            56.594291398612405\tXYZ\t1971-01-01T00:00:00.000000Z
                            """);
            // good
            Assert.assertTrue(TestMatchFunctionFactory.assertAPI(sqlExecutionContext));
        });
    }

    @Test
    public void testLatestByMissingKeyValues() throws Exception {
        // no index
        assertQuery("select * from x where b in ('XYZ','HYRX') latest on k partition by b")
                .ddl("create table x as " +
                        "(" +
                        "select" +
                        " rnd_double(0)*100 a," +
                        " rnd_symbol(5,4,4,1) b," +
                        " timestamp_sequence(0, 100000000000) k" +
                        " from" +
                        " long_sequence(20)" +
                        ") timestamp(k) partition by DAY")
                .timestamp("k")
                .expectSize()
                .mutateWith("insert into x select * from (" +
                        "select" +
                        " rnd_double(0)*100," +
                        " 'XYZ'," +
                        " to_timestamp('1971', 'yyyy') t" +
                        " from long_sequence(1)" +
                        ") timestamp(t)")
                .returns("""
                        a\tb\tk
                        12.026122412833129\tHYRX\t1970-01-11T10:00:00.000000Z
                        """, """
                        a\tb\tk
                        12.026122412833129\tHYRX\t1970-01-11T10:00:00.000000Z
                        56.594291398612405\tXYZ\t1971-01-01T00:00:00.000000Z
                        """);
    }

    @Test
    public void testLatestByMissingKeyValuesFiltered() throws Exception {
        TestMatchFunctionFactory.clear();
        assertMemoryLeak(() -> {
            assertQuery("select * from x where b in ('XYZ', 'HYRX') and a > 30 and test_match() latest on k partition by b")
                    .ddl("create table x as " +
                            "(" +
                            "select" +
                            " rnd_double(0)*100 a," +
                            " rnd_symbol(5,4,4,1) b," +
                            " timestamp_sequence(0, 100000000000) k" +
                            " from" +
                            " long_sequence(20)" +
                            ") timestamp(k) partition by DAY")
                    .timestamp("k")
                    .expectSize()
                    .noLeakCheck()
                    .mutateWith("insert into x select * from (" +
                            "select" +
                            " rnd_double(0)*100," +
                            " 'XYZ'," +
                            " to_timestamp('1971', 'yyyy') t" +
                            " from long_sequence(1)" +
                            ") timestamp(t)")
                    .returns("""
                            a\tb\tk
                            97.71103146051203\tHYRX\t1970-01-07T22:40:00.000000Z
                            """, """
                            a\tb\tk
                            97.71103146051203\tHYRX\t1970-01-07T22:40:00.000000Z
                            56.594291398612405\tXYZ\t1971-01-01T00:00:00.000000Z
                            """);
            // good
            Assert.assertTrue(TestMatchFunctionFactory.assertAPI(sqlExecutionContext));
        });
    }

    @Test
    public void testLatestByMissingKeyValuesIndexed() throws Exception {
        assertQuery("select * from x where b in ('XYZ', 'HYRX') latest on k partition by b")
                .ddl("create table x as " +
                        "(" +
                        "select" +
                        " rnd_double(0)*100 a," +
                        " rnd_symbol(5,4,4,1) b," +
                        " timestamp_sequence(0, 100000000000) k" +
                        " from" +
                        " long_sequence(20)" +
                        "), index(b) timestamp(k) partition by DAY")
                .timestamp("k")
                .expectSize()
                .mutateWith("insert into x select * from (" +
                        "select" +
                        " rnd_double(0)*100," +
                        " 'XYZ'," +
                        " to_timestamp('1971', 'yyyy') t" +
                        " from long_sequence(1)" +
                        ") timestamp(t)")
                .returns("""
                        a\tb\tk
                        12.026122412833129\tHYRX\t1970-01-11T10:00:00.000000Z
                        """, """
                        a\tb\tk
                        12.026122412833129\tHYRX\t1970-01-11T10:00:00.000000Z
                        56.594291398612405\tXYZ\t1971-01-01T00:00:00.000000Z
                        """);
    }

    @Test
    public void testLatestByMissingKeyValuesIndexedFiltered() throws Exception {
        TestMatchFunctionFactory.clear();
        assertQuery("select * from x where b in ('XYZ', 'HYRX') and a > 30 and test_match() latest on k partition by b")
                .ddl("create table x as " +
                        "(" +
                        "select" +
                        " rnd_double(0)*100 a," +
                        " rnd_symbol(5,4,4,1) b," +
                        " timestamp_sequence(0, 10000000000) k" +
                        " from" +
                        " long_sequence(300)" +
                        "), index(b) timestamp(k) partition by DAY")
                .timestamp("k")
                .expectSize()
                .mutateWith("insert into x select * from (" +
                        "select" +
                        " 88.1," +
                        " 'XYZ'," +
                        " to_timestamp('1971', 'yyyy') t" +
                        " from long_sequence(1)" +
                        ") timestamp(t)")
                .returns("""
                        a\tb\tk
                        54.55175324785665\tHYRX\t1970-02-02T07:00:00.000000Z
                        """, """
                        a\tb\tk
                        54.55175324785665\tHYRX\t1970-02-02T07:00:00.000000Z
                        88.1\tXYZ\t1971-01-01T00:00:00.000000Z
                        """);
        // good
        Assert.assertTrue(TestMatchFunctionFactory.assertAPI(sqlExecutionContext));
    }

    @Test
    public void testLatestByMultiColumnPlusFilter0() throws Exception {
        testLatestByMultiColumnPlusFilter("create table tab(" +
                "    id symbol, " +
                "    name symbol, " +
                "    value double, " +
                "    ts timestamp" +
                ") timestamp(ts)");
    }

    @Test
    public void testLatestByMultiColumnPlusFilter1() throws Exception {
        testLatestByMultiColumnPlusFilter("create table tab(" +
                "    id symbol, " +
                "    name symbol, " +
                "    value double, " +
                "    ts timestamp" +
                ") timestamp(ts) partition by DAY");
    }

    @Test
    public void testLatestByMultiColumnPlusFilter2() throws Exception {
        testLatestByMultiColumnPlusFilter("create table tab(" +
                "    id symbol index, " +
                "    name symbol, " +
                "    value double, " +
                "    ts timestamp" +
                ") timestamp(ts) partition by DAY");
    }

    @Test
    public void testLatestByMultiColumnPlusFilter3() throws Exception {
        testLatestByMultiColumnPlusFilter("create table tab(" +
                "    id symbol, " +
                "    name symbol index, " +
                "    value double, " +
                "    ts timestamp" +
                ") timestamp(ts) partition by DAY");
    }

    @Test
    public void testLatestByMultiColumnPlusFilter4() throws Exception {
        testLatestByMultiColumnPlusFilter("create table tab(" +
                "    id symbol index, " +
                "    name symbol index, " +
                "    value double, " +
                "    ts timestamp" +
                ") timestamp(ts) partition by DAY");
    }

    @Test
    public void testLatestByMultiColumnPlusFilter5() throws Exception {
        testLatestByMultiColumnPlusFilter("create table tab(" +
                "    id symbol index, " +
                "    name symbol index, " +
                "    value double, " +
                "    ts timestamp" +
                ") timestamp(ts)");
    }

    @Test
    public void testLatestByMultiColumnPlusFilter6() throws Exception {
        testLatestByMultiColumnPlusFilter("create table tab(" +
                "    id symbol, " +
                "    name symbol index, " +
                "    value double, " +
                "    ts timestamp" +
                ") timestamp(ts)");
    }

    @Test
    public void testLatestByMultiColumnPlusFilter7() throws Exception {
        testLatestByMultiColumnPlusFilter("create table tab(" +
                "    id symbol index, " +
                "    name symbol, " +
                "    value double, " +
                "    ts timestamp" +
                ") timestamp(ts)");
    }

    @Test
    public void testLatestByMultipleColumns() throws Exception {
        assertQuery("select * from balances latest on timestamp partition by cust_id, balance_ccy")
                .ddl("""
                        create table balances (
                        \tcust_id int,\s
                        \tbalance_ccy symbol,\s
                        \tbalance double,\s
                        \tstatus byte,\s
                        \ttimestamp timestamp
                        ) timestamp(timestamp)""")
                .timestamp("timestamp")
                .expectSize()
                .mutateWith("insert into balances select * from (" +
                        " select" +
                        " abs(rnd_int()) % 4," +
                        " rnd_str('USD', 'GBP', 'EUR')," +
                        " rnd_double()," +
                        " rnd_byte(0,1)," +
                        " cast(0 as timestamp) timestamp" +
                        " from long_sequence(150)" +
                        ") timestamp (timestamp)")
                .returns("cust_id\tbalance_ccy\tbalance\tstatus\ttimestamp\n", """
                        cust_id\tbalance_ccy\tbalance\tstatus\ttimestamp
                        3\tUSD\t0.8796413468565342\t0\t1970-01-01T00:00:00.000000Z
                        3\tEUR\t0.011099265671968506\t0\t1970-01-01T00:00:00.000000Z
                        1\tEUR\t0.10747511833573742\t1\t1970-01-01T00:00:00.000000Z
                        1\tGBP\t0.15274858078119136\t1\t1970-01-01T00:00:00.000000Z
                        0\tGBP\t0.07383464174908916\t1\t1970-01-01T00:00:00.000000Z
                        2\tEUR\t0.30062011052460846\t0\t1970-01-01T00:00:00.000000Z
                        1\tUSD\t0.12454054765285283\t0\t1970-01-01T00:00:00.000000Z
                        0\tUSD\t0.3124458010612313\t0\t1970-01-01T00:00:00.000000Z
                        2\tUSD\t0.7943185767500432\t1\t1970-01-01T00:00:00.000000Z
                        2\tGBP\t0.4388864091771264\t1\t1970-01-01T00:00:00.000000Z
                        0\tEUR\t0.5921457770297527\t1\t1970-01-01T00:00:00.000000Z
                        3\tGBP\t0.31861843394057765\t1\t1970-01-01T00:00:00.000000Z
                        """);
    }

    @Test
    public void testLatestByNonExistingColumn() throws Exception {
        assertQuery("select * from x latest on k partition by y")
                .ddl("create table x as " +
                        "(" +
                        "select" +
                        " rnd_double(0)*100 a," +
                        " rnd_symbol(5,4,4,1) b," +
                        " timestamp_sequence(0, 100000000000) k" +
                        " from" +
                        " long_sequence(20)" +
                        "), index(b) timestamp(k) partition by DAY")
                .fails(41, "Invalid column");
    }

    @Test
    public void testLatestByNonIndexedKeyValueWithFilterAndIndexedBindVariable() throws Exception {
        bindVariableService.clear();
        bindVariableService.setStr(0, "HYRX");
        testLatestByKeyValueWithBindVariable("select * from x where b = $1 and a != 0 latest on k partition by b", false);
    }

    @Test
    public void testLatestByNonIndexedKeyValueWithFilterAndNamedBindVariable() throws Exception {
        bindVariableService.clear();
        bindVariableService.setStr("b", "HYRX");
        testLatestByKeyValueWithBindVariable("select * from x where b = :b and a != 0 latest on k partition by b", false);
    }

    @Test
    public void testLatestByNonIndexedKeyValueWithIndexedBindVariable() throws Exception {
        bindVariableService.clear();
        bindVariableService.setStr(0, "HYRX");
        testLatestByKeyValueWithBindVariable("select * from x where b = $1 latest on k partition by b", false);
    }

    @Test
    public void testLatestByNonIndexedKeyValueWithNamedBindVariable() throws Exception {
        bindVariableService.clear();
        bindVariableService.setStr("b", "HYRX");
        testLatestByKeyValueWithBindVariable("select * from x where b = :b latest on k partition by b", false);
    }

    @Test
    public void testLatestByNonIndexedKeyValuesWithIndexedBindVariable() throws Exception {
        bindVariableService.clear();
        bindVariableService.setStr(0, "HYRX");
        bindVariableService.setStr(1, "VTJW");
        testLatestByKeyValuesWithBindVariable("select * from x where b in ($1,$2) latest on k partition by b", false);
    }

    @Test
    public void testLatestByNonIndexedKeyValuesWithNamedBindVariable() throws Exception {
        bindVariableService.clear();
        bindVariableService.setStr("b1", "HYRX");
        bindVariableService.setStr("b2", "VTJW");
        testLatestByKeyValuesWithBindVariable("select * from x where b in (:b1,:b2) latest on k partition by b", false);
    }

    @Test
    public void testLatestByOnSubQueryWithRandomAccessSupport() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table tab(" +
                    "    id symbol, " +
                    "    name symbol, " +
                    "    value long, " +
                    "    ts timestamp, " +
                    "    other_ts timestamp" +
                    ") timestamp(ts) partition by day");

            execute("insert into tab values ('d1', 'c1', 111, 1, 3)");
            execute("insert into tab values ('d1', 'c1', 112, 2, 2)");
            execute("insert into tab values ('d1', 'c1', 113, 3, 1)");
            execute("insert into tab values ('d1', 'c2', 121, 2, 1)");
            execute("insert into tab values ('d1', 'c2', 122, 3, 2)");
            execute("insert into tab values ('d1', 'c2', 123, 4, 3)");
            execute("insert into tab values ('d2', 'c1', 211, 3, 3)");
            execute("insert into tab values ('d2', 'c1', 212, 4, 3)");
            execute("insert into tab values ('d2', 'c2', 221, 5, 4)");
            execute("insert into tab values ('d2', 'c2', 222, 6, 5)");

            // LatestBy light emits ordinary sub-query winners in map order without a designated
            // timestamp. Only scalar-expiry expansion can opt into the direct-table hoist.
            assertQuery("(tab where name in ('c1')) latest on ts partition by id")
                    .noLeakCheck()
                    .expectSize()
                    .withPlanContaining("LatestBy light")
                    .withBatchPlan("""
                            ---------------------------------------
                            | Id | Operation    | Table | Workers |
                            ---------------------------------------
                            |  0 | Latest By    |       |       1 |
                            |* 1 | └─Table Scan | tab   |       1 |
                            ---------------------------------------
                            
                              0 - keys: [id]
                                  timestamp: ts
                              1 - filter: name IN ('c1')
                            """)
                    .returns("""
                            id\tname\tvalue\tts\tother_ts
                            d1\tc1\t113\t1970-01-01T00:00:00.000003Z\t1970-01-01T00:00:00.000001Z
                            d2\tc1\t212\t1970-01-01T00:00:00.000004Z\t1970-01-01T00:00:00.000003Z
                            """);

            // Ordering the input by another timestamp still leaves the latest-by output in map order.
            assertQuery("(tab where name in ('c1') order by other_ts) latest on ts partition by id")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tname\tvalue\tts\tother_ts
                            d1\tc1\t113\t1970-01-01T00:00:00.000003Z\t1970-01-01T00:00:00.000001Z
                            d2\tc1\t212\t1970-01-01T00:00:00.000004Z\t1970-01-01T00:00:00.000003Z
                            """);

            // Projecting a subset of the winners does not restore timestamp ordering.
            assertQuery("select value, ts from (tab where name in ('c1')) latest on ts partition by id")
                    .noLeakCheck()
                    .expectSize()
                    .withPlanContaining("LatestBy light")
                    .withBatchPlan("""
                            -------------------------------------------
                            | Id | Operation        | Table | Workers |
                            -------------------------------------------
                            |  0 | Projection       |       |       1 |
                            |  1 | └─Latest By      |       |       1 |
                            |  2 |   └─Projection   |       |       1 |
                            |* 3 |     └─Table Scan | tab   |       1 |
                            -------------------------------------------
                            
                              0 - columns: [value, ts]
                              1 - keys: [id]
                                  timestamp: ts
                              2 - columns: [id, value, ts]
                              3 - filter: name IN ('c1')
                            """)
                    .returns("""
                            value\tts
                            113\t1970-01-01T00:00:00.000003Z
                            212\t1970-01-01T00:00:00.000004Z
                            """);

            // latest by designated timestamp, partition by multiple columns
            assertQuery("(tab where name in ('c1','c2')) latest on ts partition by id, name")
                    .noLeakCheck()
                    .expectSize()
                    .withPlanContaining("LatestBy light")
                    .withBatchPlan("""
                            ---------------------------------------
                            | Id | Operation    | Table | Workers |
                            ---------------------------------------
                            |  0 | Latest By    |       |       1 |
                            |* 1 | └─Table Scan | tab   |       1 |
                            ---------------------------------------
                            
                              0 - keys: [id, name]
                                  timestamp: ts
                              1 - filter: name IN ('c1', 'c2')
                            """)
                    .returns("""
                            id\tname\tvalue\tts\tother_ts
                            d1\tc1\t113\t1970-01-01T00:00:00.000003Z\t1970-01-01T00:00:00.000001Z
                            d1\tc2\t123\t1970-01-01T00:00:00.000004Z\t1970-01-01T00:00:00.000003Z
                            d2\tc1\t212\t1970-01-01T00:00:00.000004Z\t1970-01-01T00:00:00.000003Z
                            d2\tc2\t222\t1970-01-01T00:00:00.000006Z\t1970-01-01T00:00:00.000005Z
                            """);

            // Choosing winners by a non-designated timestamp also keeps LatestBy light without
            // advertising timestamp ordering.
            assertQuery("(tab where name in ('c1') order by other_ts) latest on other_ts partition by id")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tname\tvalue\tts\tother_ts
                            d1\tc1\t111\t1970-01-01T00:00:00.000001Z\t1970-01-01T00:00:00.000003Z
                            d2\tc1\t212\t1970-01-01T00:00:00.000004Z\t1970-01-01T00:00:00.000003Z
                            """);

            // latest by non-designated timestamp, no order
            // note: other_ts is equal for both 211 and 212 records, so it's fine that
            // the second returned row is different from the ordered by query
            assertQuery("(tab where name in ('c1')) latest on other_ts partition by id")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tname\tvalue\tts\tother_ts
                            d1\tc1\t111\t1970-01-01T00:00:00.000001Z\t1970-01-01T00:00:00.000003Z
                            d2\tc1\t212\t1970-01-01T00:00:00.000004Z\t1970-01-01T00:00:00.000003Z
                            """);

            // empty sub-query
            assertQuery("(tab where name in ('c3')) latest on ts partition by id")
                    .noLeakCheck()
                    .expectSize()
                    .withPlanContaining("LatestBy light")
                    .withBatchPlan("""
                            ---------------------------------------
                            | Id | Operation    | Table | Workers |
                            ---------------------------------------
                            |  0 | Latest By    |       |       1 |
                            |* 1 | └─Table Scan | tab   |       1 |
                            ---------------------------------------
                            
                              0 - keys: [id]
                                  timestamp: ts
                              1 - filter: name IN ('c3')
                            """)
                    .returns("id\tname\tvalue\tts\tother_ts\n");
        });
    }

    @Test
    public void testLatestByOnSubQueryWithoutRandomAccessSupport() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table tab(" +
                    "    id symbol, " +
                    "    name symbol, " +
                    "    value long, " +
                    "    ts timestamp, " +
                    "    other_ts timestamp" +
                    ") timestamp(ts) partition by day");

            execute("insert into tab values ('d1', 'c1', 111, 1, 3)");
            execute("insert into tab values ('d1', 'c1', 112, 2, 2)");
            execute("insert into tab values ('d1', 'c1', 113, 3, 1)");
            execute("insert into tab values ('d1', 'c2', 121, 2, 1)");
            execute("insert into tab values ('d1', 'c2', 122, 3, 2)");
            execute("insert into tab values ('d1', 'c2', 123, 4, 3)");
            execute("insert into tab values ('d2', 'c1', 211, 3, 3)");
            execute("insert into tab values ('d2', 'c1', 212, 4, 3)");
            execute("insert into tab values ('d2', 'c2', 221, 5, 4)");
            execute("insert into tab values ('d2', 'c2', 222, 6, 5)");

            // select all columns
            assertQuery("(select id, name, max(value) value, max(ts) ts from tab sample by 1T align to first observation) latest on ts partition by id order by 1, 2")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tname\tvalue\tts
                            d1\tc2\t123\t1970-01-01T00:00:00.000004Z
                            d2\tc2\t222\t1970-01-01T00:00:00.000006Z
                            """);

            // partition by multiple columns
            assertQuery("(select id, name, max(value) value, max(ts) ts from tab sample by 1T align to first observation) latest on ts partition by id, name order by 1, 2")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            id\tname\tvalue\tts
                            d1\tc1\t113\t1970-01-01T00:00:00.000003Z
                            d1\tc2\t123\t1970-01-01T00:00:00.000004Z
                            d2\tc1\t212\t1970-01-01T00:00:00.000004Z
                            d2\tc2\t222\t1970-01-01T00:00:00.000006Z
                            """);

            // select subset of columns
            assertQuery("select value, ts from (select id, name, max(value) value, max(ts) ts from tab sample by 1T align to first observation) latest on ts partition by id order by 1, 2")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            value\tts
                            123\t1970-01-01T00:00:00.000004Z
                            222\t1970-01-01T00:00:00.000006Z
                            """);

            // empty sub-query
            assertQuery("(select id, name, max(value) value, max(ts) ts from tab where id in('c3') sample by 1T align to first observation) latest on ts partition by id order by 1, 2")
                    .noLeakCheck()
                    .expectSize()
                    .returns("id\tname\tvalue\tts\n");
        });
    }

    @Test
    public void testLatestBySelectAllFilteredBySymbolInAllIndexed() throws Exception {
        testLatestBySelectAllFilteredBySymbolIn("""
                create table x (
                  ts timestamp,
                  node symbol index,
                  metric symbol index,
                  value long)\s
                  timestamp(ts) partition by day""");
    }

    @Test
    public void testLatestBySelectAllFilteredBySymbolInNoIndexes() throws Exception {
        testLatestBySelectAllFilteredBySymbolIn("""
                create table x (
                  ts timestamp,
                  node symbol,
                  metric symbol,
                  value long)\s
                  timestamp(ts) partition by day""");
    }

    @Test
    public void testLatestBySelectAllFilteredBySymbolInPartiallyIndexed1() throws Exception {
        testLatestBySelectAllFilteredBySymbolIn("""
                create table x (
                  ts timestamp,
                  node symbol index,
                  metric symbol,
                  value long)\s
                  timestamp(ts) partition by day""");
    }

    @Test
    public void testLatestBySelectAllFilteredBySymbolInPartiallyIndexed2() throws Exception {
        testLatestBySelectAllFilteredBySymbolIn("""
                create table x (
                  ts timestamp,
                  node symbol,
                  metric symbol index,
                  value long)\s
                  timestamp(ts) partition by day""");
    }

    @Test
    public void testLatestBySubQuery() throws Exception {
        // no index
        assertQuery("select * from x where b in (select list('RXGZ', 'HYRX', null) a from long_sequence(10)) latest on k partition by b")
                .ddl("create table x as " +
                        "(" +
                        "select" +
                        " rnd_double(0)*100 a," +
                        " rnd_symbol(5,4,4,1) b," +
                        " timestamp_sequence(0, 100000000000) k" +
                        " from" +
                        " long_sequence(20)" +
                        ") timestamp(k) partition by DAY")
                .timestamp("k")
                .expectSize()
                .mutateWith("insert into x select * from (" +
                        "select" +
                        " rnd_double(0)*100," +
                        " 'RXGZ'," +
                        " to_timestamp('1971', 'yyyy') t" +
                        " from long_sequence(1)" +
                        ") timestamp(t)")
                .returns("""
                        a\tb\tk
                        23.90529010846525\tRXGZ\t1970-01-03T07:33:20.000000Z
                        12.026122412833129\tHYRX\t1970-01-11T10:00:00.000000Z
                        40.455469747939254\t\t1970-01-22T23:46:40.000000Z
                        """, """
                        a\tb\tk
                        12.026122412833129\tHYRX\t1970-01-11T10:00:00.000000Z
                        40.455469747939254\t\t1970-01-22T23:46:40.000000Z
                        56.594291398612405\tRXGZ\t1971-01-01T00:00:00.000000Z
                        """);
    }

    @Test
    public void testLatestBySubQueryDeferred() throws Exception {
        // no index
        assertQuery("select * from x where b in (select list('RXGZ', 'HYRX', null, 'UCLA') a from long_sequence(10)) latest on k partition by b")
                .ddl("create table x as " +
                        "(" +
                        "select" +
                        " rnd_double(0)*100 a," +
                        " rnd_symbol(5,4,4,1) b," +
                        " timestamp_sequence(0, 100000000000) k" +
                        " from" +
                        " long_sequence(20)" +
                        ") timestamp(k) partition by DAY")
                .timestamp("k")
                .expectSize()
                .mutateWith("insert into x select * from (" +
                        "select" +
                        " rnd_double(0)*100," +
                        " 'UCLA'," +
                        " to_timestamp('1971', 'yyyy') t" +
                        " from long_sequence(1)" +
                        ") timestamp(t)")
                .returns("""
                        a\tb\tk
                        23.90529010846525\tRXGZ\t1970-01-03T07:33:20.000000Z
                        12.026122412833129\tHYRX\t1970-01-11T10:00:00.000000Z
                        40.455469747939254\t\t1970-01-22T23:46:40.000000Z
                        """, """
                        a\tb\tk
                        23.90529010846525\tRXGZ\t1970-01-03T07:33:20.000000Z
                        12.026122412833129\tHYRX\t1970-01-11T10:00:00.000000Z
                        40.455469747939254\t\t1970-01-22T23:46:40.000000Z
                        56.594291398612405\tUCLA\t1971-01-01T00:00:00.000000Z
                        """);
    }

    @Test
    public void testLatestBySubQueryDeferredFiltered() throws Exception {
        TestMatchFunctionFactory.clear();
        assertMemoryLeak(() -> {
            // no index
            assertQuery("select * from x where b in (select rnd_symbol('RXGZ', 'HYRX', null, 'UCLA') a from long_sequence(10))" +
                    " and a > 12 and a < 50 and test_match()" +
                    " latest on k partition by b")
                    .ddl("create table x as " +
                            "(" +
                            "select" +
                            " rnd_double(0)*100 a," +
                            " rnd_symbol(5,4,4,1) b," +
                            " timestamp_sequence(0, 100000000000) k" +
                            " from" +
                            " long_sequence(20)" +
                            ") timestamp(k) partition by DAY")
                    .timestamp("k")
                    .expectSize()
                    .noLeakCheck()
                    .mutateWith("insert into x select * from (" +
                            "select" +
                            " 33.46," +
                            " 'UCLA'," +
                            " to_timestamp('1971', 'yyyy') t" +
                            " from long_sequence(1)" +
                            ") timestamp(t)")
                    .returns("""
                            a\tb\tk
                            23.90529010846525\tRXGZ\t1970-01-03T07:33:20.000000Z
                            12.026122412833129\tHYRX\t1970-01-11T10:00:00.000000Z
                            40.455469747939254\t\t1970-01-22T23:46:40.000000Z
                            """, """
                            a\tb\tk
                            23.90529010846525\tRXGZ\t1970-01-03T07:33:20.000000Z
                            12.026122412833129\tHYRX\t1970-01-11T10:00:00.000000Z
                            40.455469747939254\t\t1970-01-22T23:46:40.000000Z
                            33.46\tUCLA\t1971-01-01T00:00:00.000000Z
                            """);
            // good
            Assert.assertTrue(TestMatchFunctionFactory.assertAPI(sqlExecutionContext));
        });
    }

    @Test
    public void testLatestBySubQueryDeferredIndexed() throws Exception {
        assertQuery("select * from x where b in (select list('RXGZ', 'HYRX', null, 'UCLA') a from long_sequence(10)) latest on k partition by b")
                .ddl("create table x as " +
                        "(" +
                        "select" +
                        " rnd_double(0)*100 a," +
                        " rnd_symbol(5,4,4,1) b," +
                        " timestamp_sequence(0, 100000000000) k" +
                        " from" +
                        " long_sequence(20)" +
                        "), index(b) timestamp(k) partition by DAY")
                .timestamp("k")
                .expectSize()
                .mutateWith("insert into x select * from (" +
                        "select" +
                        " rnd_double(0)*100," +
                        " 'UCLA'," +
                        " to_timestamp('1971', 'yyyy') t" +
                        " from long_sequence(1)" +
                        ") timestamp(t)")
                .returns("""
                        a\tb\tk
                        23.90529010846525\tRXGZ\t1970-01-03T07:33:20.000000Z
                        12.026122412833129\tHYRX\t1970-01-11T10:00:00.000000Z
                        40.455469747939254\t\t1970-01-22T23:46:40.000000Z
                        """, """
                        a\tb\tk
                        23.90529010846525\tRXGZ\t1970-01-03T07:33:20.000000Z
                        12.026122412833129\tHYRX\t1970-01-11T10:00:00.000000Z
                        40.455469747939254\t\t1970-01-22T23:46:40.000000Z
                        56.594291398612405\tUCLA\t1971-01-01T00:00:00.000000Z
                        """);
    }

    @Test
    public void testLatestBySubQueryDeferredIndexedFiltered() throws Exception {
        TestMatchFunctionFactory.clear();
        assertMemoryLeak(() -> {
            assertQuery("select * from x where b in (select rnd_symbol('RXGZ', 'HYRX', null, 'UCLA') a from long_sequence(10))" +
                    " and a > 12 and a < 50 and test_match()" +
                    " latest on k partition by b")
                    .ddl("create table x as " +
                            "(" +
                            "select" +
                            " rnd_double(0)*100 a," +
                            " rnd_symbol(5,4,4,1) b," +
                            " timestamp_sequence(0, 100000000000) k" +
                            " from" +
                            " long_sequence(20)" +
                            "), index(b) timestamp(k) partition by DAY")
                    .timestamp("k")
                    .expectSize()
                    .noLeakCheck()
                    .mutateWith("insert into x select * from (" +
                            "select" +
                            " 33.46," +
                            " 'UCLA'," +
                            " to_timestamp('1971', 'yyyy') t" +
                            " from long_sequence(1)" +
                            ") timestamp(t)")
                    .returns("""
                            a\tb\tk
                            23.90529010846525\tRXGZ\t1970-01-03T07:33:20.000000Z
                            12.026122412833129\tHYRX\t1970-01-11T10:00:00.000000Z
                            40.455469747939254\t\t1970-01-22T23:46:40.000000Z
                            """, """
                            a\tb\tk
                            23.90529010846525\tRXGZ\t1970-01-03T07:33:20.000000Z
                            12.026122412833129\tHYRX\t1970-01-11T10:00:00.000000Z
                            40.455469747939254\t\t1970-01-22T23:46:40.000000Z
                            33.46\tUCLA\t1971-01-01T00:00:00.000000Z
                            """);
            Assert.assertTrue(TestMatchFunctionFactory.assertAPI(sqlExecutionContext));
        });
    }

    @Test
    public void testLatestBySubQueryFiltered() throws Exception {
        TestMatchFunctionFactory.clear();
        assertMemoryLeak(() -> {
            // no index
            assertQuery("select * from x where b in (select rnd_symbol('RXGZ', 'HYRX', null) a from long_sequence(10))" +
                    " and a > 12 and a < 50 and test_match()" +
                    " latest on k partition by b")
                    .ddl("create table x as " +
                            "(" +
                            "select" +
                            " rnd_double(0)*100 a," +
                            " rnd_symbol(5,4,4,1) b," +
                            " timestamp_sequence(0, 100000000000) k" +
                            " from" +
                            " long_sequence(20)" +
                            ") timestamp(k) partition by DAY")
                    .timestamp("k")
                    .expectSize()
                    .noLeakCheck()
                    .mutateWith("insert into x select * from (" +
                            "select" +
                            " 33.46," +
                            " 'RXGZ'," +
                            " to_timestamp('1971', 'yyyy') t" +
                            " from long_sequence(1)" +
                            ") timestamp(t)")
                    .returns("""
                            a\tb\tk
                            23.90529010846525\tRXGZ\t1970-01-03T07:33:20.000000Z
                            12.026122412833129\tHYRX\t1970-01-11T10:00:00.000000Z
                            40.455469747939254\t\t1970-01-22T23:46:40.000000Z
                            """, """
                            a\tb\tk
                            12.026122412833129\tHYRX\t1970-01-11T10:00:00.000000Z
                            40.455469747939254\t\t1970-01-22T23:46:40.000000Z
                            33.46\tRXGZ\t1971-01-01T00:00:00.000000Z
                            """);
            Assert.assertTrue(TestMatchFunctionFactory.assertAPI(sqlExecutionContext));
        });
    }

    @Test
    public void testLatestBySubQueryIndexed() throws Exception {
        assertQuery("select * from x where b in (select list('RXGZ', 'HYRX', null) a from long_sequence(10)) latest on k partition by b")
                .ddl("create table x as " +
                        "(" +
                        "select" +
                        " rnd_double(0)*100 a," +
                        " rnd_symbol(5,4,4,1) b," +
                        " timestamp_sequence(0, 100000000000) k" +
                        " from" +
                        " long_sequence(20)" +
                        "), index(b) timestamp(k) partition by DAY")
                .timestamp("k")
                .expectSize()
                .mutateWith("insert into x select * from (" +
                        "select" +
                        " rnd_double(0)*100," +
                        " 'RXGZ'," +
                        " to_timestamp('1971', 'yyyy') t" +
                        " from long_sequence(1)" +
                        ") timestamp(t)")
                .returns("""
                        a\tb\tk
                        23.90529010846525\tRXGZ\t1970-01-03T07:33:20.000000Z
                        12.026122412833129\tHYRX\t1970-01-11T10:00:00.000000Z
                        40.455469747939254\t\t1970-01-22T23:46:40.000000Z
                        """, """
                        a\tb\tk
                        12.026122412833129\tHYRX\t1970-01-11T10:00:00.000000Z
                        40.455469747939254\t\t1970-01-22T23:46:40.000000Z
                        56.594291398612405\tRXGZ\t1971-01-01T00:00:00.000000Z
                        """);
    }

    @Test
    public void testLatestBySubQueryIndexedFiltered() throws Exception {
        TestMatchFunctionFactory.clear();
        assertMemoryLeak(() -> {
            assertQuery("select * from x where b in (select rnd_symbol('RXGZ', 'HYRX', null) a from long_sequence(10))" +
                    " and a > 12 and a < 50 and test_match()" +
                    " latest on k partition by b")
                    .ddl("create table x as " +
                            "(" +
                            "select" +
                            " rnd_double(0)*100 a," +
                            " rnd_symbol(5,4,4,1) b," +
                            " timestamp_sequence(0, 100000000000) k" +
                            " from" +
                            " long_sequence(20)" +
                            "),index(b) timestamp(k) partition by DAY")
                    .timestamp("k")
                    .expectSize()
                    .noLeakCheck()
                    .mutateWith("insert into x select * from (" +
                            "select" +
                            " 33.46," +
                            " 'RXGZ'," +
                            " to_timestamp('1971', 'yyyy') t" +
                            " from long_sequence(1)" +
                            ") timestamp(t)")
                    .returns("""
                            a\tb\tk
                            23.90529010846525\tRXGZ\t1970-01-03T07:33:20.000000Z
                            12.026122412833129\tHYRX\t1970-01-11T10:00:00.000000Z
                            40.455469747939254\t\t1970-01-22T23:46:40.000000Z
                            """, """
                            a\tb\tk
                            12.026122412833129\tHYRX\t1970-01-11T10:00:00.000000Z
                            40.455469747939254\t\t1970-01-22T23:46:40.000000Z
                            33.46\tRXGZ\t1971-01-01T00:00:00.000000Z
                            """);
            Assert.assertTrue(TestMatchFunctionFactory.assertAPI(sqlExecutionContext));
        });
    }

    @Test
    public void testLatestBySubQueryIndexedIntColumn() throws Exception {
        assertQuery("select * from x where b in (select 1 a from long_sequence(4)) latest on k partition by b")
                .ddl("create table x as " +
                        "(" +
                        "select" +
                        " rnd_double(0)*100 a," +
                        " rnd_symbol(5,4,4,1) b," +
                        " timestamp_sequence(0, 100000000000) k" +
                        " from" +
                        " long_sequence(20)" +
                        "), index(b) timestamp(k) partition by DAY")
                .fails(35, "supported column types are VARCHAR, SYMBOL and STRING, found: INT");
    }

    @Test
    public void testLatestBySubQueryIndexedStrColumn() throws Exception {
        assertQuery("select * from x where b in (select 'RXGZ' from long_sequence(4)) latest on k partition by b")
                .ddl("create table x as " +
                        "(" +
                        "select" +
                        " rnd_double(0)*100 a," +
                        " rnd_symbol(5,4,4,1) b," +
                        " timestamp_sequence(0, 100000000000) k" +
                        " from" +
                        " long_sequence(20)" +
                        "), index(b) timestamp(k) partition by DAY")
                .timestamp("k")
                .expectSize()
                .mutateWith("insert into x select * from (" +
                        "select" +
                        " rnd_double(0)*100," +
                        " 'RXGZ'," +
                        " to_timestamp('1971', 'yyyy') t" +
                        " from long_sequence(1)" +
                        ") timestamp(t)")
                .returns("""
                        a\tb\tk
                        23.90529010846525\tRXGZ\t1970-01-03T07:33:20.000000Z
                        """, """
                        a\tb\tk
                        56.594291398612405\tRXGZ\t1971-01-01T00:00:00.000000Z
                        """);
    }

    @Test
    public void testLatestBySupportedColumnTypes0() throws Exception {
        testLatestBySupportedColumnTypes(
                "create table tab (" +
                        "    boolean boolean, " +
                        "    short short, " +
                        "    int int, " +
                        "    long long, " +
                        "    long256 long256, " +
                        "    char char, " +
                        "    string string, " +
                        "    symbol symbol, " +
                        "    ts timestamp" +
                        ") timestamp(ts)"
        );
    }

    @Test
    public void testLatestBySupportedColumnTypes1() throws Exception {
        testLatestBySupportedColumnTypes(
                "create table tab (" +
                        "    boolean boolean, " +
                        "    short short, " +
                        "    int int, " +
                        "    long long, " +
                        "    long256 long256, " +
                        "    char char, " +
                        "    string string, " +
                        "    symbol symbol, " +
                        "    ts timestamp" +
                        ") timestamp(ts) partition by DAY"
        );
    }

    @Test
    public void testLatestBySupportedColumnTypes2() throws Exception {
        configOverrideUseWithinLatestByOptimisation();

        testLatestBySupportedColumnTypes(
                "create table tab (" +
                        "    boolean boolean, " +
                        "    short short, " +
                        "    int int, " +
                        "    long long, " +
                        "    long256 long256, " +
                        "    char char, " +
                        "    string string, " +
                        "    symbol symbol index, " +
                        "    ts timestamp" +
                        ") timestamp(ts)"
        );
    }

    @Test
    public void testLatestBySupportedColumnTypes3() throws Exception {
        configOverrideUseWithinLatestByOptimisation();

        testLatestBySupportedColumnTypes(
                "create table tab (" +
                        "    boolean boolean, " +
                        "    short short, " +
                        "    int int, " +
                        "    long long, " +
                        "    long256 long256, " +
                        "    char char, " +
                        "    string string, " +
                        "    symbol symbol index, " +
                        "    ts timestamp" +
                        ") timestamp(ts) partition by DAY"
        );
    }

    @Test
    public void testLatestByTimestampInclusion() throws Exception {
        assertQuery("select ts, market_type, avg(bid_price) FROM market_updates LATEST ON ts PARTITION BY market_type SAMPLE BY 1s ALIGN TO FIRST OBSERVATION")
                .ddl("create table market_updates as (" +
                        "select " +
                        "rnd_symbol('aaa','bbb') market_type, " +
                        "rnd_double() bid_price, " +
                        "timestamp_sequence(0,1) ts " +
                        "from long_sequence(10000000)" +
                        ") timestamp(ts)")
                .timestamp("ts")
                .noRandomAccess()
                .returns("""
                        ts\tmarket_type\tavg
                        1970-01-01T00:00:09.999996Z\taaa\t0.02110922811597793
                        1970-01-01T00:00:09.999996Z\tbbb\t0.344021345830156
                        """);
    }

    @Test
    public void testLatestByUnsupportedColumnTypes() throws Exception {
        // unsupported: [BINARY]
        CharSequence createTableDDL = "create table comprehensive as (" +
                "    select" +
                "        rnd_bin(10, 20, 2) binary, " +
                "        timestamp_sequence(0, 1000000000) ts" +
                "    from long_sequence(10)" +
                ") timestamp(ts) partition by DAY";
        CharSequence expectedTail = "invalid type, only [BOOLEAN, BYTE, SHORT, INT, LONG, DATE, TIMESTAMP, FLOAT, DOUBLE, LONG128, LONG256, CHAR, STRING, VARCHAR, SYMBOL, UUID, GEOHASH, IPv4] are supported in LATEST ON";
        execute(createTableDDL);
        for (String[] nameType : new String[][]{
                {"binary", "BINARY"}}) {
            assertQuery("comprehensive latest on ts partition by " + nameType[0])
                    .fails(40, String.format("%s (%s): %s", nameType[0], nameType[1], expectedTail));
        }
    }

    @Test
    public void testLatestByValue() throws Exception {
        // no index
        assertQuery("select * from x where b = 'HNR' latest on k partition by b")
                .ddl("create table x as " +
                        "(" +
                        "select " +
                        " rnd_double(0)*100 a," +
                        " rnd_str(2,4,4) b," +
                        " timestamp_sequence(0, 100000000000) k" +
                        " from" +
                        " long_sequence(20)" +
                        ") timestamp(k) partition by DAY")
                .timestamp("k")
                .sizeMayVary()
                .mutateWith("insert into x select * from (" +
                        "select" +
                        " rnd_double(0)*100," +
                        " 'HNR'," +
                        " to_timestamp('1971', 'yyyy') t" +
                        " from long_sequence(1)" +
                        ") timestamp(t)")
                .returns("""
                        a\tb\tk
                        65.08594025855301\tHNR\t1970-01-02T03:46:40.000000Z
                        """, """
                        a\tb\tk
                        34.56897991538844\tHNR\t1971-01-01T00:00:00.000000Z
                        """);
    }

    @Test
    public void testLeftJoinDoesNotRequireTimestamp() throws Exception {
        assertMemoryLeak(() -> {
            execute("create TABLE sensors (ID LONG, make STRING, city STRING);");
            execute(
                    """
                            INSERT INTO sensors
                            SELECT
                                x ID, --increasing integer
                                rnd_str('Eberle', 'Honeywell', 'Omron', 'United Automation', 'RS Pro') make,
                                rnd_str('New York', 'Miami', 'Boston', 'Chicago', 'San Francisco') city
                            FROM long_sequence(10000) x;"""
            );

            execute(
                    """
                            CREATE TABLE readings
                            AS(
                                SELECT
                                    x ID,
                                    timestamp_sequence(to_timestamp('2019-10-17T00:00:00', 'yyyy-MM-ddTHH:mm:ss'), rnd_long(1,10,0) * 100000L) ts,
                                    rnd_double(0)*8 + 15 temp,
                                    rnd_long(0, 10000, 0) sensorId
                                FROM long_sequence(10000000) x)
                            TIMESTAMP(ts)
                            PARTITION BY MONTH;"""
            );

            assertQuery("""
                    SELECT ts, a.city, a.make, avg(temp)
                    FROM readings timestamp(ts)
                    JOIN
                        (SELECT ID sensId, city, make
                        FROM sensors
                        WHERE city='Miami' AND make='Omron') a
                    ON readings.sensorId = a.sensId
                    WHERE ts in '2019-10-21;1d'
                    SAMPLE BY 1h ALIGN TO FIRST OBSERVATION;""")
                    .noLeakCheck()
                    .noRandomAccess()
                    .timestamp("ts")
                    .returns("""
                            ts\tcity\tmake\tavg
                            2019-10-21T00:00:33.400000Z\tMiami\tOmron\t18.932566749129236
                            2019-10-21T01:00:33.400000Z\tMiami\tOmron\t18.802647154761893
                            2019-10-21T02:00:33.400000Z\tMiami\tOmron\t19.03035744821532
                            2019-10-21T03:00:33.400000Z\tMiami\tOmron\t18.804900907023185
                            2019-10-21T04:00:33.400000Z\tMiami\tOmron\t19.123091392621898
                            2019-10-21T05:00:33.400000Z\tMiami\tOmron\t18.78896500447384
                            2019-10-21T06:00:33.400000Z\tMiami\tOmron\t19.035384774448648
                            2019-10-21T07:00:33.400000Z\tMiami\tOmron\t18.962130361474422
                            2019-10-21T08:00:33.400000Z\tMiami\tOmron\t19.053135989612862
                            2019-10-21T09:00:33.400000Z\tMiami\tOmron\t19.06031649712395
                            2019-10-21T10:00:33.400000Z\tMiami\tOmron\t18.905183164733987
                            2019-10-21T11:00:33.400000Z\tMiami\tOmron\t19.25110121789431
                            2019-10-21T12:00:33.400000Z\tMiami\tOmron\t18.949748689865256
                            2019-10-21T13:00:33.400000Z\tMiami\tOmron\t18.879919778920833
                            2019-10-21T14:00:33.400000Z\tMiami\tOmron\t18.860652952600383
                            2019-10-21T15:00:33.400000Z\tMiami\tOmron\t18.887336270163946
                            2019-10-21T16:00:33.400000Z\tMiami\tOmron\t19.024634888199024
                            2019-10-21T17:00:33.400000Z\tMiami\tOmron\t18.790227608308893
                            2019-10-21T18:00:33.400000Z\tMiami\tOmron\t19.19110337386028
                            2019-10-21T19:00:33.400000Z\tMiami\tOmron\t19.264680712259782
                            2019-10-21T20:00:33.400000Z\tMiami\tOmron\t19.040759013405363
                            2019-10-21T21:00:33.400000Z\tMiami\tOmron\t18.880447260735636
                            2019-10-21T22:00:33.400000Z\tMiami\tOmron\t18.931106673084784
                            2019-10-21T23:00:33.400000Z\tMiami\tOmron\t18.893692358480305
                            """);
        });
    }

    @Test
    public void testLessNoOpFilter() throws Exception {
        assertQuery("select t7.c0 from t7 where t7.c0 < t7.c0")
                .ddl("create table t7 as (select 42 as c0 from long_sequence(1))")
                .returns("c0\n");
    }

    @Test
    public void testLessOrEqualsNoOpFilter() throws Exception {
        assertQuery("select t7.c0 from t7 where t7.c0 <= t7.c0")
                .ddl("create table t7 as (select 42 as c0 from long_sequence(1))")
                .returns("""
                        c0
                        42
                        """);
    }

    @Test
    public void testLimitOverflow() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table x as (select x from long_sequence(10))");
            assertQuery("x limit -9223372036854775807-1, -1")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            x
                            1
                            2
                            3
                            4
                            5
                            6
                            7
                            8
                            9
                            """);
        });
    }

    @Test
    public void testLongCursor() throws Exception {
        assertQuery("select * from long_sequence(10)")
                .expectSize()
                .returns("""
                        x
                        1
                        2
                        3
                        4
                        5
                        6
                        7
                        8
                        9
                        10
                        """);


        // test another record count

        assertQuery("select * from long_sequence(20)")
                .expectSize()
                .returns("""
                        x
                        1
                        2
                        3
                        4
                        5
                        6
                        7
                        8
                        9
                        10
                        11
                        12
                        13
                        14
                        15
                        16
                        17
                        18
                        19
                        20
                        """);

        // test 0 record count

        assertQuery("select * from long_sequence(0)")
                .expectSize()
                .returns("x\n");

        assertQuery("select * from long_sequence(-2)")
                .expectSize()
                .returns("x\n");
    }

    @Test
    public void testMaxDoubleColumn() throws Exception {
        final String expected = "a\tk\n";

        assertQuery("x where 1 = 0")
                .ddl("create table x as " +
                        "(" +
                        "select" +
                        " rnd_double(0)*100 a," +
                        " timestamp_sequence(0, 10000) k" +
                        " from" +
                        " long_sequence(1200000)" +
                        ") timestamp(k) partition by DAY")
                .timestamp("k")
                .expectSize()
                .returns(expected);
    }

    @Test
    public void testMaxDoubleColumnWithnulls() throws Exception {
        final String expected = "a\tk\n";

        assertQuery("x where 1 = 0")
                .ddl("create table x as " +
                        "(" +
                        "select" +
                        " rnd_double(2)*100 a," +
                        " timestamp_sequence(0, 10000) k" +
                        " from" +
                        " long_sequence(120)" +
                        ") timestamp(k) partition by DAY")
                .timestamp("k")
                .expectSize()
                .returns(expected);
    }

    @Test
    public void testMinDoubleColumn() throws Exception {
        final String expected = "a\tk\n";

        assertQuery("x where 1 = 0")
                .ddl("create table x as " +
                        "(" +
                        "select" +
                        " rnd_double(0)*100 a," +
                        " timestamp_sequence(0, 10000) k" +
                        " from" +
                        " long_sequence(1200000)" +
                        ") timestamp(k) partition by DAY")
                .timestamp("k")
                .expectSize()
                .returns(expected);
    }

    @Test
    public void testMinDoubleColumnWithnulls() throws Exception {
        final String expected = "a\tk\n";

        assertQuery("x where 1 = 0")
                .ddl("create table x as " +
                        "(" +
                        "select" +
                        " rnd_double(2)*100 a," +
                        " timestamp_sequence(0, 10000) k" +
                        " from" +
                        " long_sequence(120)" +
                        ") timestamp(k) partition by DAY")
                .timestamp("k")
                .expectSize()
                .returns(expected);
    }

    @Test
    public void testNamedBindVariableInWhere() throws Exception {
        assertMemoryLeak(() -> {
            bindVariableService.clear();
            bindVariableService.setLong("var", 10);

            assertQuery("select x from long_sequence(100) where x = :var")
                    .noLeakCheck()
                    .returns("""
                            x
                            10
                            """);
        });
    }

    @Test
    public void testNonAggFunctionWithAggFunctionSampleBy() throws Exception {
        assertMemoryLeak(() -> {
            assertQuery("select day(ts), isin, last(start_price) from xetra where isin='cc' sample by 1d align to first observation")
                    .ddl("create table xetra as (" +
                            "select" +
                            " rnd_symbol('aa', 'bb', 'cc') isin," +
                            " rnd_double() start_price," +
                            " timestamp_sequence(0, 1000000) ts" +
                            " from long_sequence(10000)" +
                            ") timestamp(ts)")
                    .noRandomAccess()
                    .returns("""
                            day\tisin\tlast
                            1\tcc\t0.7544827361952741
                            """);

            assertQuery("select day(ts), isin, last(start_price) from xetra where isin='cc' sample by 1d align to calendar")
                    .noRandomAccess()
                    .returns("""
                            day\tisin\tlast
                            1\tcc\t0.7544827361952741
                            """);
        });
    }

    @Test
    public void testNonAggFunctionWithAggFunctionSampleBySubQuery() throws Exception {
        assertMemoryLeak(() -> {
            assertQuery(//                "select day(ts), isin, last(start_price) from xetra where isin='cc' sample by 1d",
                    "select day(ts), isin, last from (select ts, isin, last(start_price) from xetra where isin='cc' sample by 1d align to first observation)")
                    .ddl("create table xetra as (" +
                            "select" +
                            " rnd_symbol('aa', 'bb', 'cc') isin," +
                            " rnd_double() start_price," +
                            " timestamp_sequence(0, 1000000) ts" +
                            " from long_sequence(10000)" +
                            ") timestamp(ts)")
                    .noRandomAccess()
                    .returns("""
                            day\tisin\tlast
                            1\tcc\t0.7544827361952741
                            """);

            assertQuery("select day(ts), isin, last from (select ts, isin, last(start_price) from xetra where isin='cc' sample by 1d align to calendar)")
                    .noRandomAccess()
                    .returns("""
                            day\tisin\tlast
                            1\tcc\t0.7544827361952741
                            """);
        });
    }

    @Test
    public void testNotBetweenOnSymbolFails() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tn (s SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            execute("""
                    INSERT INTO tn VALUES
                        ('A', '2026-01-01T00:00:00.000000Z'),
                        ('B', '2026-01-01T00:00:01.000000Z'),
                        ('C', '2026-01-01T00:00:02.000000Z'),
                        ('D', '2026-01-01T00:00:03.000000Z')
                    """);
            execute("CREATE TABLE ti AS (SELECT * FROM tn), INDEX(s) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            final String message = "there is no matching operator `between` with the argument type: SYMBOL";
            for (String table : new String[]{"tn", "ti"}) {
                assertExceptionNoLeakCheck("SELECT s FROM " + table + " WHERE s NOT BETWEEN 'A' AND 'C'", 29, message);
                assertExceptionNoLeakCheck("SELECT s FROM " + table + " WHERE s NOT BETWEEN 'A' AND 'C' AND s = 'B'", 29, message);
                assertExceptionNoLeakCheck("SELECT s FROM " + table + " WHERE s NOT BETWEEN 'A' AND 'C' LATEST ON ts PARTITION BY s", 29, message);
            }
            bindVariableService.clear();
            bindVariableService.setStr(0, "A");
            bindVariableService.setStr(1, "C");
            TestUtils.assertEquals(
                    printSqlOrError("SELECT s FROM tn WHERE s NOT BETWEEN $1 AND $2"),
                    printSqlOrError("SELECT s FROM ti WHERE s NOT BETWEEN $1 AND $2")
            );
            // more distinct values than cairo.sql.max.symbol.not.equals.count
            execute("INSERT INTO ti SELECT 'k' || x, '2026-01-02'::TIMESTAMP FROM long_sequence(100)");
            assertExceptionNoLeakCheck("SELECT s FROM ti WHERE s NOT BETWEEN 'A' AND 'C'", 29, message);
        });
    }

    @Test
    public void testOrderBy() throws Exception {
        final String expected = """
                a\tb\tk
                11.427984775756228\t\t1970-01-01T00:00:00.000000Z
                26.922103479744898\t\t1970-01-13T17:33:20.000000Z
                32.881769076795045\t\t1970-01-06T18:53:20.000000Z
                40.455469747939254\t\t1970-01-22T23:46:40.000000Z
                45.6344569609078\t\t1970-01-21T20:00:00.000000Z
                52.98405941762054\t\t1970-01-14T21:20:00.000000Z
                57.93466326862211\t\t1970-01-10T06:13:20.000000Z
                80.01121139739173\t\t1970-01-19T12:26:40.000000Z
                87.99634725391621\t\t1970-01-05T15:06:40.000000Z
                92.050039469858\t\t1970-01-20T16:13:20.000000Z
                97.5019885372507\t\t1970-01-17T04:53:20.000000Z
                12.026122412833129\tHYRX\t1970-01-11T10:00:00.000000Z
                97.71103146051203\tHYRX\t1970-01-07T22:40:00.000000Z
                23.90529010846525\tRXGZ\t1970-01-03T07:33:20.000000Z
                """;

        assertQuery("select * from x where b in (select list('RXGZ', 'HYRX', null) a from long_sequence(10))" +
                " order by b,a,x.a")
                .ddl("create table x as " +
                        "(" +
                        "select" +
                        " rnd_double(0)*100 a," +
                        " rnd_symbol(5,4,4,1) b," +
                        " timestamp_sequence(0, 100000000000) k" +
                        " from" +
                        " long_sequence(20)" +
                        ") timestamp(k) partition by DAY")
                .mutateWith("insert into x select * from (" +
                        "select" +
                        " rnd_double(0)*100," +
                        " 'RXGZ'," +
                        " to_timestamp('1971', 'yyyy') t" +
                        " from long_sequence(1)" +
                        ") timestamp(t)")
                .returns(expected, expected +
                        "56.594291398612405\tRXGZ\t1971-01-01T00:00:00.000000Z\n");
    }

    @Test
    public void testOrderByAllSupported() throws Exception {
        final String expected = """
                a\tb\tc\td\te\tf\tg\ti\tj\tk\tl\tm\tn
                -2099411412\ttrue\t\tnull\tnull\t119\t2015-09-08T05:51:33.432Z\tPEHN\t8196152051414471878\t1970-01-01T05:16:40.000000Z\t17\t00000000 05 2b 73 51 cf c3 7e c0 1d 6c a9 65 81 ad 79 87\tYWXBBZVRLPT
                -2088317486\tfalse\tU\t0.7446000371089992\tnull\t651\t2015-07-18T10:50:24.009Z\tVTJW\t3446015290144635451\t1970-01-01T01:06:40.000000Z\t8\t00000000 92 fe 69 38 e1 77 9a e7 0c 89 14 58\tUMLGLHMLLEOY
                -2077041000\ttrue\tM\t0.7340656260730631\t0.50258905\t345\t2015-02-16T05:23:30.407Z\t\t-8534688874718947140\t1970-01-01T01:40:00.000000Z\t34\t00000000 1c 0b 20 a2 86 89 37 11 2c 14\tUSZMZVQE
                -1915752164\tfalse\tI\t0.8786111112537701\t0.9966377\t403\t2015-08-19T00:36:24.375Z\tCPSW\t-8506266080452644687\t1970-01-01T02:30:00.000000Z\t6\t00000000 9a ef 88 cb 4b a1 cf cf 41 7d a6\t
                -1508370878\tfalse\t\tnull\tnull\t400\t2015-07-23T20:17:04.236Z\tHYRX\t-7146439436217962540\t1970-01-01T04:43:20.000000Z\t27\t00000000 fa 8d ac 3d 98 a0 ad 9a 5d df dc 72 d7 97 cb f6
                00000010 2c 23\tVLOMPBETTTKRIV
                -1271909747\ttrue\tB\tnull\t0.1250304\t524\t2015-02-23T11:11:04.998Z\t\t-8955092533521658248\t1970-01-01T00:16:40.000000Z\t3\t00000000 de e4 7c d2 35 07 42 fc 31 79\tRSZSRYRFBVTMHG
                -1234141625\tfalse\tC\t0.06381657870188628\t0.76062524\t397\t2015-02-14T21:43:16.924Z\tHYRX\t-8888027247206813045\t1970-01-01T01:56:40.000000Z\t10\t00000000 b3 14 33 80 c9 eb a3 67 7a 1a 79 e4 35 e4\tUIZULIGYVFZFK
                -1172180184\tfalse\tS\t0.5891216483879789\t0.28200203\t886\t\tPEHN\t1761725072747471430\t1970-01-01T00:50:00.000000Z\t27\t\tIQBZXIOVIKJS
                -857795778\ttrue\t\t0.07828020681514525\t0.23945916\t519\t2015-06-12T11:35:40.668Z\tPEHN\t5360746485515325739\t1970-01-01T02:46:40.000000Z\t43\t\tDMIGQZVK
                -682294338\ttrue\tG\t0.9153044839960652\t0.79431856\t646\t2015-11-20T14:44:35.439Z\t\t8432832362817764490\t1970-01-01T05:00:00.000000Z\t38\t\tBOSEPGIUQZHEISQH
                -42049305\tfalse\tW\t0.4698648140712085\t0.89116156\t264\t2015-04-25T07:53:52.476Z\t\t-5296023984443079410\t1970-01-01T03:20:00.000000Z\t17\t00000000 9f 13 8f bb 2a 4b af 8f 89 df 35 8f\tOQKYHQQ
                33027131\tfalse\tS\t0.15369837085455984\t0.50830877\t107\t2015-08-04T00:55:25.323Z\t\t-8966711730402783587\t1970-01-01T03:53:20.000000Z\t48\t00000000 00 6b dd 18 fe 71 76 bc 45 24 cd 13 00 7c fb 01\tGZJYYFLSVIHDWWL
                131103569\ttrue\tO\tnull\tnull\t658\t2015-12-24T01:28:12.922Z\tVTJW\t-7745861463408011425\t1970-01-01T03:36:40.000000Z\t43\t\tKXEJCTIZKYFLU
                161592763\ttrue\tZ\t0.18769708157331322\t0.16381371\t137\t2015-03-12T05:14:11.462Z\t\t7522482991756933150\t1970-01-01T00:33:20.000000Z\t43\t00000000 06 ac 37 c8 cd 82 89 2b 4d 5f f6 46 90 c3 b3 59
                00000010 8e e5 61 2f\tQOLYXWC
                971963578\ttrue\t\t0.22347827811588927\t0.73472875\t925\t2015-01-03T11:24:48.587Z\tPEHN\t-8851773155849999621\t1970-01-01T04:10:00.000000Z\t40\t00000000 89 a3 83 64 de d6 fd c4 5b c4 e9 19 47\tXHQUTZOD
                976011946\ttrue\tU\t0.24001459007748394\t0.9292491\t379\t\tVTJW\t3820631780839257855\t1970-01-01T02:13:20.000000Z\t12\t00000000 8a b3 14 cd 47 0b 0c 39 12 f7 05 10 f4\tGMXUKLGMXSLUQDYO
                1150448121\ttrue\tC\t0.600707072503926\t0.7397816\t663\t2015-08-17T00:23:29.874Z\tVTJW\t8873452284097498126\t1970-01-01T04:26:40.000000Z\t48\t00000000 c5 60 b7 d1 5a 0c e9 db 51 13 4d 59 20 c9 37 a1
                00000010 00\t
                1194691156\tfalse\tQ\tnull\t0.29150975\t348\t\tHYRX\t9026435187365103026\t1970-01-01T03:03:20.000000Z\t13\t00000000 71 3d 20 e2 37 f2 64 43 84 55 a0 dd 44 11 e2 a3\tIWZNFKPEVMC
                1431425139\tfalse\t\t0.30716667810043663\t0.4274704\t181\t2015-07-26T11:59:20.003Z\t\t-8546113611224784332\t1970-01-01T01:23:20.000000Z\t11\t00000000 d8 57 91 88 28 a5 18 93 bd 0b\tJOXPKRGIIHYH
                1569490116\tfalse\tZ\tnull\t0.7611029\t428\t2015-05-16T20:27:48.158Z\tVTJW\t-8671107786057422727\t1970-01-01T00:00:00.000000Z\t26\t00000000 68 61 26 af 19 c4 95 94 36 53 49\tFOWLPD
                """;

        assertQuery("x order by a,b,c,d,e,f,g,i,j,k,l,n")
                .ddl("create table x as " +
                        "(" +
                        "select" +
                        " rnd_int() a," +
                        " rnd_boolean() b," +
                        " rnd_str(1,1,2) c," +
                        " rnd_double(2) d," +
                        " rnd_float(2) e," +
                        " rnd_short(10,1024) f," +
                        " rnd_date(to_date('2015', 'yyyy'), to_date('2016', 'yyyy'), 2) g," +
                        " rnd_symbol(4,4,4,2) i," +
                        " rnd_long() j," +
                        " timestamp_sequence(0, 1000000000) k," +
                        " rnd_byte(2,50) l," +
                        " rnd_bin(10, 20, 2) m," +
                        " rnd_str(5,16,2) n" +
                        " from" +
                        " long_sequence(20)" +
                        ") timestamp(k) partition by NONE")
                .expectSize()
                .mutateWith("insert into x(a,d,c,k) select * from (" +
                        "select" +
                        " 1194691157," +
                        " rnd_double(0)*100," +
                        " 'RXGZ'," +
                        " to_timestamp('1971', 'yyyy') t" +
                        " from long_sequence(1)" +
                        ") timestamp(t)")
                .returns(expected, """
                        a\tb\tc\td\te\tf\tg\ti\tj\tk\tl\tm\tn
                        -2099411412\ttrue\t\tnull\tnull\t119\t2015-09-08T05:51:33.432Z\tPEHN\t8196152051414471878\t1970-01-01T05:16:40.000000Z\t17\t00000000 05 2b 73 51 cf c3 7e c0 1d 6c a9 65 81 ad 79 87\tYWXBBZVRLPT
                        -2088317486\tfalse\tU\t0.7446000371089992\tnull\t651\t2015-07-18T10:50:24.009Z\tVTJW\t3446015290144635451\t1970-01-01T01:06:40.000000Z\t8\t00000000 92 fe 69 38 e1 77 9a e7 0c 89 14 58\tUMLGLHMLLEOY
                        -2077041000\ttrue\tM\t0.7340656260730631\t0.50258905\t345\t2015-02-16T05:23:30.407Z\t\t-8534688874718947140\t1970-01-01T01:40:00.000000Z\t34\t00000000 1c 0b 20 a2 86 89 37 11 2c 14\tUSZMZVQE
                        -1915752164\tfalse\tI\t0.8786111112537701\t0.9966377\t403\t2015-08-19T00:36:24.375Z\tCPSW\t-8506266080452644687\t1970-01-01T02:30:00.000000Z\t6\t00000000 9a ef 88 cb 4b a1 cf cf 41 7d a6\t
                        -1508370878\tfalse\t\tnull\tnull\t400\t2015-07-23T20:17:04.236Z\tHYRX\t-7146439436217962540\t1970-01-01T04:43:20.000000Z\t27\t00000000 fa 8d ac 3d 98 a0 ad 9a 5d df dc 72 d7 97 cb f6
                        00000010 2c 23\tVLOMPBETTTKRIV
                        -1271909747\ttrue\tB\tnull\t0.1250304\t524\t2015-02-23T11:11:04.998Z\t\t-8955092533521658248\t1970-01-01T00:16:40.000000Z\t3\t00000000 de e4 7c d2 35 07 42 fc 31 79\tRSZSRYRFBVTMHG
                        -1234141625\tfalse\tC\t0.06381657870188628\t0.76062524\t397\t2015-02-14T21:43:16.924Z\tHYRX\t-8888027247206813045\t1970-01-01T01:56:40.000000Z\t10\t00000000 b3 14 33 80 c9 eb a3 67 7a 1a 79 e4 35 e4\tUIZULIGYVFZFK
                        -1172180184\tfalse\tS\t0.5891216483879789\t0.28200203\t886\t\tPEHN\t1761725072747471430\t1970-01-01T00:50:00.000000Z\t27\t\tIQBZXIOVIKJS
                        -857795778\ttrue\t\t0.07828020681514525\t0.23945916\t519\t2015-06-12T11:35:40.668Z\tPEHN\t5360746485515325739\t1970-01-01T02:46:40.000000Z\t43\t\tDMIGQZVK
                        -682294338\ttrue\tG\t0.9153044839960652\t0.79431856\t646\t2015-11-20T14:44:35.439Z\t\t8432832362817764490\t1970-01-01T05:00:00.000000Z\t38\t\tBOSEPGIUQZHEISQH
                        -42049305\tfalse\tW\t0.4698648140712085\t0.89116156\t264\t2015-04-25T07:53:52.476Z\t\t-5296023984443079410\t1970-01-01T03:20:00.000000Z\t17\t00000000 9f 13 8f bb 2a 4b af 8f 89 df 35 8f\tOQKYHQQ
                        33027131\tfalse\tS\t0.15369837085455984\t0.50830877\t107\t2015-08-04T00:55:25.323Z\t\t-8966711730402783587\t1970-01-01T03:53:20.000000Z\t48\t00000000 00 6b dd 18 fe 71 76 bc 45 24 cd 13 00 7c fb 01\tGZJYYFLSVIHDWWL
                        131103569\ttrue\tO\tnull\tnull\t658\t2015-12-24T01:28:12.922Z\tVTJW\t-7745861463408011425\t1970-01-01T03:36:40.000000Z\t43\t\tKXEJCTIZKYFLU
                        161592763\ttrue\tZ\t0.18769708157331322\t0.16381371\t137\t2015-03-12T05:14:11.462Z\t\t7522482991756933150\t1970-01-01T00:33:20.000000Z\t43\t00000000 06 ac 37 c8 cd 82 89 2b 4d 5f f6 46 90 c3 b3 59
                        00000010 8e e5 61 2f\tQOLYXWC
                        971963578\ttrue\t\t0.22347827811588927\t0.73472875\t925\t2015-01-03T11:24:48.587Z\tPEHN\t-8851773155849999621\t1970-01-01T04:10:00.000000Z\t40\t00000000 89 a3 83 64 de d6 fd c4 5b c4 e9 19 47\tXHQUTZOD
                        976011946\ttrue\tU\t0.24001459007748394\t0.9292491\t379\t\tVTJW\t3820631780839257855\t1970-01-01T02:13:20.000000Z\t12\t00000000 8a b3 14 cd 47 0b 0c 39 12 f7 05 10 f4\tGMXUKLGMXSLUQDYO
                        1150448121\ttrue\tC\t0.600707072503926\t0.7397816\t663\t2015-08-17T00:23:29.874Z\tVTJW\t8873452284097498126\t1970-01-01T04:26:40.000000Z\t48\t00000000 c5 60 b7 d1 5a 0c e9 db 51 13 4d 59 20 c9 37 a1
                        00000010 00\t
                        1194691156\tfalse\tQ\tnull\t0.29150975\t348\t\tHYRX\t9026435187365103026\t1970-01-01T03:03:20.000000Z\t13\t00000000 71 3d 20 e2 37 f2 64 43 84 55 a0 dd 44 11 e2 a3\tIWZNFKPEVMC
                        1194691157\tfalse\tRXGZ\t88.69397617459538\tnull\t0\t\t\tnull\t1971-01-01T00:00:00.000000Z\t0\t\t
                        1431425139\tfalse\t\t0.30716667810043663\t0.4274704\t181\t2015-07-26T11:59:20.003Z\t\t-8546113611224784332\t1970-01-01T01:23:20.000000Z\t11\t00000000 d8 57 91 88 28 a5 18 93 bd 0b\tJOXPKRGIIHYH
                        1569490116\tfalse\tZ\tnull\t0.7611029\t428\t2015-05-16T20:27:48.158Z\tVTJW\t-8671107786057422727\t1970-01-01T00:00:00.000000Z\t26\t00000000 68 61 26 af 19 c4 95 94 36 53 49\tFOWLPD
                        """);
    }

    @Test
    public void testOrderByFull() throws Exception {
        assertQuery(// we have 'sample by fill(none)' because it doesn't support
                // random record access, which is what we intend on testing
                "select b, sum(a), k from x sample by 3h fill(none) align to first observation order by b")
                .ddl("create table x as " +
                        "(" +
                        "select" +
                        " rnd_double(0)*100 a," +
                        " rnd_str(3,3,2) b," +
                        " timestamp_sequence(172800000000, 3600000000) k" +
                        " from" +
                        " long_sequence(20)" +
                        ") timestamp(k) partition by NONE")
                .mutateWith("insert into x select * from (" +
                        "select" +
                        " rnd_double(0)*100 a," +
                        " rnd_str(3,3,2) b," +
                        " timestamp_sequence(277200000000, 3600000000) k" +
                        " from" +
                        " long_sequence(5)" +
                        ") timestamp(k)")
                .returns("""
                        b\tsum\tk
                        \t19.202208853547866\t1970-01-03T00:00:00.000000Z
                        \t32.5403220015421\t1970-01-03T18:00:00.000000Z
                        BHF\t87.99634725391621\t1970-01-03T06:00:00.000000Z
                        CPS\t80.43224099968394\t1970-01-03T00:00:00.000000Z
                        DEY\t66.93837147631712\t1970-01-03T03:00:00.000000Z
                        DOT\t45.659895188239794\t1970-01-03T15:00:00.000000Z
                        DXY\t2.1651819007252326\t1970-01-03T06:00:00.000000Z
                        EDR\t96.87423276940171\t1970-01-03T09:00:00.000000Z
                        FBV\t77.63904674818694\t1970-01-03T12:00:00.000000Z
                        JMY\t38.642336707855875\t1970-01-03T12:00:00.000000Z
                        KGH\t56.594291398612405\t1970-01-03T15:00:00.000000Z
                        OFJ\t34.35685332942956\t1970-01-03T09:00:00.000000Z
                        OOZ\t49.00510449885239\t1970-01-03T12:00:00.000000Z
                        PGW\t55.99161804800813\t1970-01-03T03:00:00.000000Z
                        RSZ\t41.38164748227684\t1970-01-03T09:00:00.000000Z
                        UOJ\t63.81607531178513\t1970-01-03T06:00:00.000000Z
                        UXI\t34.91070363730514\t1970-01-03T03:00:00.000000Z
                        XPE\t20.447441837877754\t1970-01-03T00:00:00.000000Z
                        YCT\t57.78947915182423\t1970-01-03T18:00:00.000000Z
                        ZOU\t65.90341607692226\t1970-01-03T15:00:00.000000Z
                        """, """
                        b\tsum\tk
                        \t19.202208853547866\t1970-01-03T00:00:00.000000Z
                        \t32.5403220015421\t1970-01-03T18:00:00.000000Z
                        \t3.831785863680992\t1970-01-04T03:00:00.000000Z
                        \t71.33910271555844\t1970-01-04T06:00:00.000000Z
                        BHF\t87.99634725391621\t1970-01-03T06:00:00.000000Z
                        CPS\t80.43224099968394\t1970-01-03T00:00:00.000000Z
                        DEY\t66.93837147631712\t1970-01-03T03:00:00.000000Z
                        DOT\t45.659895188239794\t1970-01-03T15:00:00.000000Z
                        DXY\t2.1651819007252326\t1970-01-03T06:00:00.000000Z
                        EDR\t96.87423276940171\t1970-01-03T09:00:00.000000Z
                        FBV\t77.63904674818694\t1970-01-03T12:00:00.000000Z
                        JMY\t38.642336707855875\t1970-01-03T12:00:00.000000Z
                        KGH\t56.594291398612405\t1970-01-03T15:00:00.000000Z
                        NVT\t95.40069089049732\t1970-01-04T06:00:00.000000Z
                        OFJ\t34.35685332942956\t1970-01-03T09:00:00.000000Z
                        OOZ\t49.00510449885239\t1970-01-03T12:00:00.000000Z
                        PGW\t55.99161804800813\t1970-01-03T03:00:00.000000Z
                        RSZ\t41.38164748227684\t1970-01-03T09:00:00.000000Z
                        UOJ\t63.81607531178513\t1970-01-03T06:00:00.000000Z
                        UXI\t34.91070363730514\t1970-01-03T03:00:00.000000Z
                        WUG\t58.912164838797885\t1970-01-04T06:00:00.000000Z
                        XIO\t14.830552335848957\t1970-01-04T09:00:00.000000Z
                        XPE\t20.447441837877754\t1970-01-03T00:00:00.000000Z
                        YCT\t57.78947915182423\t1970-01-03T18:00:00.000000Z
                        ZOU\t65.90341607692226\t1970-01-03T15:00:00.000000Z
                        """);
    }

    @Test
    public void testOrderByFullSymbol() throws Exception {
        assertQuery(// we have 'sample by fill(none)' because it doesn't support
                // random record access, which is what we intend on testing
                "select b, sum(a), k from x sample by 3h fill(none) align to first observation order by b")
                .ddl("create table x as " +
                        "(" +
                        "select" +
                        " rnd_double(0)*100 a," +
                        " rnd_symbol(4,4,4,2) b," +
                        " timestamp_sequence(172800000000, 3600000000) k" +
                        " from" +
                        " long_sequence(20)" +
                        ") timestamp(k) partition by NONE")
                .mutateWith("insert into x select * from (" +
                        "select" +
                        " rnd_double(0)*100 a," +
                        " rnd_symbol(4,4,4,2) b," +
                        " timestamp_sequence(277200000000, 3600000000) k" +
                        " from" +
                        " long_sequence(5)" +
                        ") timestamp(k)")
                .returns("""
                        b\tsum\tk
                        \t144.98448717090477\t1970-01-03T00:00:00.000000Z
                        \t87.99634725391621\t1970-01-03T03:00:00.000000Z
                        \t146.37943613686184\t1970-01-03T06:00:00.000000Z
                        \t52.98405941762054\t1970-01-03T12:00:00.000000Z
                        \t177.51319993464244\t1970-01-03T15:00:00.000000Z
                        CPSW\t78.83065830055033\t1970-01-03T12:00:00.000000Z
                        HYRX\t186.00010813544145\t1970-01-03T09:00:00.000000Z
                        HYRX\t84.45258177211063\t1970-01-03T12:00:00.000000Z
                        HYRX\t157.95345554678028\t1970-01-03T18:00:00.000000Z
                        PEHN\t11.427984775756228\t1970-01-03T00:00:00.000000Z
                        PEHN\t94.84889498017726\t1970-01-03T03:00:00.000000Z
                        PEHN\t49.00510449885239\t1970-01-03T15:00:00.000000Z
                        VTJW\t40.22810626779558\t1970-01-03T09:00:00.000000Z
                        """, """
                        b\tsum\tk
                        \t144.98448717090477\t1970-01-03T00:00:00.000000Z
                        \t87.99634725391621\t1970-01-03T03:00:00.000000Z
                        \t146.37943613686184\t1970-01-03T06:00:00.000000Z
                        \t52.98405941762054\t1970-01-03T12:00:00.000000Z
                        \t177.51319993464244\t1970-01-03T15:00:00.000000Z
                        \t57.78947915182423\t1970-01-04T03:00:00.000000Z
                        \t49.42890511958454\t1970-01-04T06:00:00.000000Z
                        CPSW\t78.83065830055033\t1970-01-03T12:00:00.000000Z
                        HYRX\t186.00010813544145\t1970-01-03T09:00:00.000000Z
                        HYRX\t84.45258177211063\t1970-01-03T12:00:00.000000Z
                        HYRX\t157.95345554678028\t1970-01-03T18:00:00.000000Z
                        OUIC\t86.85154305419587\t1970-01-04T06:00:00.000000Z
                        PEHN\t11.427984775756228\t1970-01-03T00:00:00.000000Z
                        PEHN\t94.84889498017726\t1970-01-03T03:00:00.000000Z
                        PEHN\t49.00510449885239\t1970-01-03T15:00:00.000000Z
                        SDOT\t12.02416087573498\t1970-01-04T06:00:00.000000Z
                        SDOT\t65.51335839796312\t1970-01-04T09:00:00.000000Z
                        VTJW\t40.22810626779558\t1970-01-03T09:00:00.000000Z
                        """);
    }

    @Test
    public void testOrderByFullTimestampLead() throws Exception {
        assertQuery(// random record access, which is what we intend on testing
                "select b, sum(a), k from x sample by 3h fill(none) align to first observation order by k,b")
                .ddl("create table x as " +
                        "(" +
                        "select" +
                        " rnd_double(0)*100 a," +
                        " rnd_str(3,3,2) b," +
                        " timestamp_sequence(172800000000, 3600000000) k" +
                        " from" +
                        " long_sequence(20)" +
                        ") timestamp(k) partition by NONE")
                .timestamp("k")
                .mutateWith("insert into x select * from (" +
                        "select" +
                        " rnd_double(0)*100 a," +
                        " rnd_str(3,3,2) b," +
                        " timestamp_sequence(277200000000, 3600000000) k" +
                        " from" +
                        " long_sequence(5)" +
                        ") timestamp(k)")
                .returns("""
                        b\tsum\tk
                        \t19.202208853547866\t1970-01-03T00:00:00.000000Z
                        CPS\t80.43224099968394\t1970-01-03T00:00:00.000000Z
                        XPE\t20.447441837877754\t1970-01-03T00:00:00.000000Z
                        DEY\t66.93837147631712\t1970-01-03T03:00:00.000000Z
                        PGW\t55.99161804800813\t1970-01-03T03:00:00.000000Z
                        UXI\t34.91070363730514\t1970-01-03T03:00:00.000000Z
                        BHF\t87.99634725391621\t1970-01-03T06:00:00.000000Z
                        DXY\t2.1651819007252326\t1970-01-03T06:00:00.000000Z
                        UOJ\t63.81607531178513\t1970-01-03T06:00:00.000000Z
                        EDR\t96.87423276940171\t1970-01-03T09:00:00.000000Z
                        OFJ\t34.35685332942956\t1970-01-03T09:00:00.000000Z
                        RSZ\t41.38164748227684\t1970-01-03T09:00:00.000000Z
                        FBV\t77.63904674818694\t1970-01-03T12:00:00.000000Z
                        JMY\t38.642336707855875\t1970-01-03T12:00:00.000000Z
                        OOZ\t49.00510449885239\t1970-01-03T12:00:00.000000Z
                        DOT\t45.659895188239794\t1970-01-03T15:00:00.000000Z
                        KGH\t56.594291398612405\t1970-01-03T15:00:00.000000Z
                        ZOU\t65.90341607692226\t1970-01-03T15:00:00.000000Z
                        \t32.5403220015421\t1970-01-03T18:00:00.000000Z
                        YCT\t57.78947915182423\t1970-01-03T18:00:00.000000Z
                        """, """
                        b\tsum\tk
                        \t19.202208853547866\t1970-01-03T00:00:00.000000Z
                        CPS\t80.43224099968394\t1970-01-03T00:00:00.000000Z
                        XPE\t20.447441837877754\t1970-01-03T00:00:00.000000Z
                        DEY\t66.93837147631712\t1970-01-03T03:00:00.000000Z
                        PGW\t55.99161804800813\t1970-01-03T03:00:00.000000Z
                        UXI\t34.91070363730514\t1970-01-03T03:00:00.000000Z
                        BHF\t87.99634725391621\t1970-01-03T06:00:00.000000Z
                        DXY\t2.1651819007252326\t1970-01-03T06:00:00.000000Z
                        UOJ\t63.81607531178513\t1970-01-03T06:00:00.000000Z
                        EDR\t96.87423276940171\t1970-01-03T09:00:00.000000Z
                        OFJ\t34.35685332942956\t1970-01-03T09:00:00.000000Z
                        RSZ\t41.38164748227684\t1970-01-03T09:00:00.000000Z
                        FBV\t77.63904674818694\t1970-01-03T12:00:00.000000Z
                        JMY\t38.642336707855875\t1970-01-03T12:00:00.000000Z
                        OOZ\t49.00510449885239\t1970-01-03T12:00:00.000000Z
                        DOT\t45.659895188239794\t1970-01-03T15:00:00.000000Z
                        KGH\t56.594291398612405\t1970-01-03T15:00:00.000000Z
                        ZOU\t65.90341607692226\t1970-01-03T15:00:00.000000Z
                        \t32.5403220015421\t1970-01-03T18:00:00.000000Z
                        YCT\t57.78947915182423\t1970-01-03T18:00:00.000000Z
                        \t3.831785863680992\t1970-01-04T03:00:00.000000Z
                        \t71.33910271555844\t1970-01-04T06:00:00.000000Z
                        NVT\t95.40069089049732\t1970-01-04T06:00:00.000000Z
                        WUG\t58.912164838797885\t1970-01-04T06:00:00.000000Z
                        XIO\t14.830552335848957\t1970-01-04T09:00:00.000000Z
                        """);
    }

    @Test
    public void testOrderByLong256AndChar() throws Exception {
        final String expected = """
                a\tb\tk
                0x58dfd08eeb9cc39ecec82869edec121bc2593f82b430328d84a09f29df637e38\tB\t1970-01-12T13:46:40.000000Z
                0x9f9b2131d49fcd1d6b8139815c50d3410010cde812ce60ee0010a928bb8b9650\tC\t1970-01-01T00:00:00.000000Z
                0x10bb226eb4243e3683b91ec970b04e788a50f7ff7f6ed3305705e75fe328fa9d\tE\t1970-01-14T21:20:00.000000Z
                0x2bbfcf66bab932fc5ea744ebab75d542a937c9ce75e81607a1b56c3d802c4735\tG\t1970-01-17T04:53:20.000000Z
                0x8a538661f350d0b46f06560981acb5496adc00ebd29fdd5373dee145497c5436\tH\t1970-01-10T06:13:20.000000Z
                0x980eca62a219a0f16846d7a3aa5aecce322a2198864beb14797fa69eb8fec6cc\tH\t1970-01-03T07:33:20.000000Z
                0x73b27651a916ab1b568bc2d7a4aa860483881d4171847cf36e60a01a5b3ea0db\tI\t1970-01-05T15:06:40.000000Z
                0x4c0094500fbffdfe76fb2001fe5dfb09acea66fbe47c5e39bccb30ed7795ebc8\tJ\t1970-01-13T17:33:20.000000Z
                0x9b27eba5e9cfa1e29660300cea7db540954a62eca44acb2d71660a9b0890a2f0\tJ\t1970-01-22T23:46:40.000000Z
                0x69440048957ae05360802a2ca499f211b771e27f939096b9c356f99ae70523b5\tM\t1970-01-20T16:13:20.000000Z
                0x87aa0968faec6879a0d8cea7196b33a07e828f56aaa12bde8d076bf991c0ee88\tP\t1970-01-06T18:53:20.000000Z
                0x9c8afa23e6ca6ca17c1b058af93c08086bafc47f4abcd93b7f98b0c74238337e\tP\t1970-01-11T10:00:00.000000Z
                0x4cd64b0b0a344f8e6698c6c186b7571a9cba3ef59083484d98c2d832d83de993\tR\t1970-01-19T12:26:40.000000Z
                0x3ad08d6037d3ce8155c06051ee52138b655f87a3a21d575f610f69efe063fe79\tS\t1970-01-18T08:40:00.000000Z
                0xbacd57f41b59057caa237cfb02a208e494cfe42988a633de738bab883dc7e332\tU\t1970-01-16T01:06:40.000000Z
                0x74ce62a98a4516952705e02c613acfc405374f5fbcef4819523eb59d99c647af\tY\t1970-01-09T02:26:40.000000Z
                0xc718ab5cbb3fd261c1bf6c24be53876861b1a0b0a559551538b73d329210d277\tY\t1970-01-07T22:40:00.000000Z
                0xdb2d34586f6275fab5b2159a23565217965d4c984f0ffa8a7bcd48d8c77aa655\tY\t1970-01-02T03:46:40.000000Z
                0x2f1a8266e7921e3b716de3d25dcc2d919fa2397a5d8c84c4c1e631285c1ab288\tZ\t1970-01-04T11:20:00.000000Z
                0x9a77e857727e751a7d67d36a09a1b5bb2932c3ad61000d645277ee62a5a6e9fb\tZ\t1970-01-21T20:00:00.000000Z
                """;

        final String expected2 = """
                a\tb\tk
                0x58dfd08eeb9cc39ecec82869edec121bc2593f82b430328d84a09f29df637e38\tB\t1970-01-12T13:46:40.000000Z
                0x9f9b2131d49fcd1d6b8139815c50d3410010cde812ce60ee0010a928bb8b9650\tC\t1970-01-01T00:00:00.000000Z
                0x10bb226eb4243e3683b91ec970b04e788a50f7ff7f6ed3305705e75fe328fa9d\tE\t1970-01-14T21:20:00.000000Z
                0x2bbfcf66bab932fc5ea744ebab75d542a937c9ce75e81607a1b56c3d802c4735\tG\t1970-01-17T04:53:20.000000Z
                0x8a538661f350d0b46f06560981acb5496adc00ebd29fdd5373dee145497c5436\tH\t1970-01-10T06:13:20.000000Z
                0x980eca62a219a0f16846d7a3aa5aecce322a2198864beb14797fa69eb8fec6cc\tH\t1970-01-03T07:33:20.000000Z
                0x73b27651a916ab1b568bc2d7a4aa860483881d4171847cf36e60a01a5b3ea0db\tI\t1970-01-05T15:06:40.000000Z
                0x4c0094500fbffdfe76fb2001fe5dfb09acea66fbe47c5e39bccb30ed7795ebc8\tJ\t1970-01-13T17:33:20.000000Z
                0x9b27eba5e9cfa1e29660300cea7db540954a62eca44acb2d71660a9b0890a2f0\tJ\t1970-01-22T23:46:40.000000Z
                0x69440048957ae05360802a2ca499f211b771e27f939096b9c356f99ae70523b5\tM\t1970-01-20T16:13:20.000000Z
                0x87aa0968faec6879a0d8cea7196b33a07e828f56aaa12bde8d076bf991c0ee88\tP\t1970-01-06T18:53:20.000000Z
                0x9c8afa23e6ca6ca17c1b058af93c08086bafc47f4abcd93b7f98b0c74238337e\tP\t1970-01-11T10:00:00.000000Z
                0x4cd64b0b0a344f8e6698c6c186b7571a9cba3ef59083484d98c2d832d83de993\tR\t1970-01-19T12:26:40.000000Z
                0x3ad08d6037d3ce8155c06051ee52138b655f87a3a21d575f610f69efe063fe79\tS\t1970-01-18T08:40:00.000000Z
                0xbacd57f41b59057caa237cfb02a208e494cfe42988a633de738bab883dc7e332\tU\t1970-01-16T01:06:40.000000Z
                0xc736a8b67656c4f159d574d2ff5fb1e3687a84abb7bfac3ebedf29efb28cdcb1\tW\t1971-01-01T00:00:00.000000Z
                0x74ce62a98a4516952705e02c613acfc405374f5fbcef4819523eb59d99c647af\tY\t1970-01-09T02:26:40.000000Z
                0xc718ab5cbb3fd261c1bf6c24be53876861b1a0b0a559551538b73d329210d277\tY\t1970-01-07T22:40:00.000000Z
                0xdb2d34586f6275fab5b2159a23565217965d4c984f0ffa8a7bcd48d8c77aa655\tY\t1970-01-02T03:46:40.000000Z
                0x2f1a8266e7921e3b716de3d25dcc2d919fa2397a5d8c84c4c1e631285c1ab288\tZ\t1970-01-04T11:20:00.000000Z
                0x9a77e857727e751a7d67d36a09a1b5bb2932c3ad61000d645277ee62a5a6e9fb\tZ\t1970-01-21T20:00:00.000000Z
                """;

        assertQuery("select * from x order by b, a")
                .ddl("create table x as " +
                        "(" +
                        "select" +
                        " rnd_long256() a," +
                        " rnd_char() b," +
                        " timestamp_sequence(0, 100000000000) k" +
                        " from" +
                        " long_sequence(20)" +
                        ") timestamp(k) partition by DAY")
                .expectSize()
                .mutateWith("insert into x select * from (" +
                        "select" +
                        " rnd_long256()," +
                        " 'W'," +
                        " to_timestamp('1971', 'yyyy') t" +
                        " from long_sequence(1)" +
                        ") timestamp(t)")
                .returns(expected, expected2);
    }

    @Test
    public void testOrderByNonUnique() throws Exception {
        final String expected = """
                a\tc\tk\tn
                -1966408995\t\t1970-01-01T02:30:00.000000Z\tBZXIOVIKJSMSS
                -1470806499\t\t1970-01-01T03:53:20.000000Z\t
                -1182156192\t\t1970-01-01T04:43:20.000000Z\tGLUOHNZHZS
                -2105201404\tB\t1970-01-01T04:10:00.000000Z\tGHWVDKFL
                852921272\tC\t1970-01-01T02:13:20.000000Z\tLSUWDSWUGSHOLN
                1431775887\tC\t1970-01-01T05:16:40.000000Z\tEHNOMVELLKKHT
                -147343840\tD\t1970-01-01T05:00:00.000000Z\tOGIFOUSZMZVQEB
                -1715058769\tE\t1970-01-01T00:33:20.000000Z\tQEHBHFOWL
                1907911110\tE\t1970-01-01T03:36:40.000000Z\tPHRIPZIMNZ
                -514934130\tH\t1970-01-01T03:20:00.000000Z\t
                116799613\tI\t1970-01-01T03:03:20.000000Z\tZEPIHVLTOVLJUML
                -1148479920\tJ\t1970-01-01T00:00:00.000000Z\tPSWHYRXPEH
                -1204245663\tJ\t1970-01-01T04:26:40.000000Z\tPKRGIIHYHBOQMY
                410717394\tO\t1970-01-01T01:06:40.000000Z\tGETJR
                326010667\tS\t1970-01-01T01:23:20.000000Z\tRFBVTMHGOOZZVDZ
                1743740444\tS\t1970-01-01T02:46:40.000000Z\tTKVVSJ
                1876812930\tV\t1970-01-01T01:56:40.000000Z\tSDOTSEDYYCTGQOLY
                1545253512\tX\t1970-01-01T00:16:40.000000Z\tSXUXIBBTGPGWFFY
                -938514914\tX\t1970-01-01T00:50:00.000000Z\tBEOUOJSHRUEDRQQ
                -235358133\tY\t1970-01-01T01:40:00.000000Z\tCXZOUICWEK
                """;

        assertQuery("x order by c")
                .ddl("create table x as " +
                        "(" +
                        "select" +
                        " rnd_int() a," +
                        " rnd_str(1,1,2) c," +
                        " timestamp_sequence(0, 1000000000) k," +
                        " rnd_str(5,16,2) n" +
                        " from" +
                        " long_sequence(20)" +
                        ") timestamp(k) partition by NONE")
                .expectSize()
                .mutateWith("insert into x select * from (" +
                        "select" +
                        " rnd_int()," +
                        " 'J'," +
                        " to_timestamp('1971', 'yyyy') t," +
                        " 'APPC'" +
                        " from long_sequence(1)" +
                        ") timestamp(t)")
                .returns(expected, """
                        a\tc\tk\tn
                        -1966408995\t\t1970-01-01T02:30:00.000000Z\tBZXIOVIKJSMSS
                        -1470806499\t\t1970-01-01T03:53:20.000000Z\t
                        -1182156192\t\t1970-01-01T04:43:20.000000Z\tGLUOHNZHZS
                        -2105201404\tB\t1970-01-01T04:10:00.000000Z\tGHWVDKFL
                        852921272\tC\t1970-01-01T02:13:20.000000Z\tLSUWDSWUGSHOLN
                        1431775887\tC\t1970-01-01T05:16:40.000000Z\tEHNOMVELLKKHT
                        -147343840\tD\t1970-01-01T05:00:00.000000Z\tOGIFOUSZMZVQEB
                        -1715058769\tE\t1970-01-01T00:33:20.000000Z\tQEHBHFOWL
                        1907911110\tE\t1970-01-01T03:36:40.000000Z\tPHRIPZIMNZ
                        -514934130\tH\t1970-01-01T03:20:00.000000Z\t
                        116799613\tI\t1970-01-01T03:03:20.000000Z\tZEPIHVLTOVLJUML
                        -1148479920\tJ\t1970-01-01T00:00:00.000000Z\tPSWHYRXPEH
                        -1204245663\tJ\t1970-01-01T04:26:40.000000Z\tPKRGIIHYHBOQMY
                        1570930196\tJ\t1971-01-01T00:00:00.000000Z\tAPPC
                        410717394\tO\t1970-01-01T01:06:40.000000Z\tGETJR
                        326010667\tS\t1970-01-01T01:23:20.000000Z\tRFBVTMHGOOZZVDZ
                        1743740444\tS\t1970-01-01T02:46:40.000000Z\tTKVVSJ
                        1876812930\tV\t1970-01-01T01:56:40.000000Z\tSDOTSEDYYCTGQOLY
                        1545253512\tX\t1970-01-01T00:16:40.000000Z\tSXUXIBBTGPGWFFY
                        -938514914\tX\t1970-01-01T00:50:00.000000Z\tBEOUOJSHRUEDRQQ
                        -235358133\tY\t1970-01-01T01:40:00.000000Z\tCXZOUICWEK
                        """);
    }

    @Test
    public void testOrderByPositionalOnAggregateColumn() throws Exception {
        final String expected = """
                a\tcount
                0\t3
                1\t3
                4\t3
                5\t1
                """;

        assertQuery("select a, count(*) from x order by 2 desc, 1 asc")
                .ddl("create table x as (" +
                        "select" +
                        " rnd_int(0,5,0) a," +
                        " rnd_int() b," +
                        " timestamp_sequence(0, 1000000000) k" +
                        " from" +
                        " long_sequence(10)" +
                        ") timestamp(k) partition by NONE")
                .expectSize()
                .returns(expected);
    }

    @Test
    public void testOrderByPositionalOnAliasedAggregateColumn() throws Exception {
        final String expected = """
                col_1\tcol_cnt
                0\t3
                1\t3
                4\t3
                5\t1
                """;

        assertQuery("select a col_1, count(*) col_cnt from x order by 2 desc, 1 asc")
                .ddl("create table x as (" +
                        "select" +
                        " rnd_int(0,5,0) a," +
                        " rnd_int() b," +
                        " timestamp_sequence(0, 1000000000) k" +
                        " from" +
                        " long_sequence(10)" +
                        ") timestamp(k) partition by NONE")
                .expectSize()
                .returns(expected);
    }

    @Test
    public void testOrderByPositionalOnAliasedVirtualColumn() throws Exception {
        final String expected = """
                col_1\tcol_2\tcol_sum
                1326447242\t592859671\t1919306913
                -1436881714\t-1575378703\t1282706879
                -1191262516\t-2041844972\t1061859808
                1868723706\t-847531048\t1021192658
                1548800833\t-727724771\t821076062
                -409854405\t339631474\t-70222931
                -1148479920\t315515118\t-832964802
                73575701\t-948263339\t-874687638
                1569490116\t1573662097\t-1151815083
                806715481\t1545253512\t-1942998303
                """;

        assertQuery("select a col_1, b col_2, a+b col_sum from x order by 3 desc, 2, 1 desc")
                .ddl("create table x as (" +
                        "select" +
                        " rnd_int() a," +
                        " rnd_int() b," +
                        " timestamp_sequence(0, 1000000000) k" +
                        " from" +
                        " long_sequence(10)" +
                        ") timestamp(k) partition by NONE")
                .expectSize()
                .returns(expected);
    }

    @Test
    public void testOrderByPositionalOnVirtualColumn() throws Exception {
        final String expected = """
                a\tb\tcolumn
                1326447242\t592859671\t1919306913
                -1436881714\t-1575378703\t1282706879
                -1191262516\t-2041844972\t1061859808
                1868723706\t-847531048\t1021192658
                1548800833\t-727724771\t821076062
                -409854405\t339631474\t-70222931
                -1148479920\t315515118\t-832964802
                73575701\t-948263339\t-874687638
                1569490116\t1573662097\t-1151815083
                806715481\t1545253512\t-1942998303
                """;

        assertQuery("select a, b, a+b from x order by 3 desc, 2, 1 desc")
                .ddl("create table x as (" +
                        "select" +
                        " rnd_int() a," +
                        " rnd_int() b," +
                        " timestamp_sequence(0, 1000000000) k" +
                        " from" +
                        " long_sequence(10)" +
                        ") timestamp(k) partition by NONE")
                .expectSize()
                .returns(expected);
    }

    @Test
    public void testOrderByTimestamp() throws Exception {
        final String expected = """
                a\tb\tk
                11.427984775756228\t\t1970-01-01T00:00:00.000000Z
                23.90529010846525\tRXGZ\t1970-01-03T07:33:20.000000Z
                87.99634725391621\t\t1970-01-05T15:06:40.000000Z
                32.881769076795045\t\t1970-01-06T18:53:20.000000Z
                97.71103146051203\tHYRX\t1970-01-07T22:40:00.000000Z
                57.93466326862211\t\t1970-01-10T06:13:20.000000Z
                12.026122412833129\tHYRX\t1970-01-11T10:00:00.000000Z
                26.922103479744898\t\t1970-01-13T17:33:20.000000Z
                52.98405941762054\t\t1970-01-14T21:20:00.000000Z
                97.5019885372507\t\t1970-01-17T04:53:20.000000Z
                80.01121139739173\t\t1970-01-19T12:26:40.000000Z
                92.050039469858\t\t1970-01-20T16:13:20.000000Z
                45.6344569609078\t\t1970-01-21T20:00:00.000000Z
                40.455469747939254\t\t1970-01-22T23:46:40.000000Z
                """;

        assertQuery("select * from x where b in (select list('RXGZ', 'HYRX', null) a from long_sequence(10))" +
                " order by k")
                .ddl("create table x as " +
                        "(" +
                        "select" +
                        " rnd_double(0)*100 a," +
                        " rnd_symbol(5,4,4,1) b," +
                        " timestamp_sequence(0, 100000000000) k" +
                        " from" +
                        " long_sequence(20)" +
                        ") timestamp(k) partition by DAY")
                .timestamp("k")
                .mutateWith("insert into x select * from (" +
                        "select" +
                        " rnd_double(0)*100," +
                        " 'RXGZ'," +
                        " to_timestamp('1971', 'yyyy') t" +
                        " from long_sequence(3)" +
                        ") timestamp(t)")
                .returns(expected, expected +
                        "56.594291398612405\tRXGZ\t1971-01-01T00:00:00.000000Z\n" +
                        "88.2822836669774\tRXGZ\t1971-01-01T00:00:00.000000Z\n" +
                        "72.30015763133606\tRXGZ\t1971-01-01T00:00:00.000000Z\n");
    }

    @Test
    public void testOrderByTimestampLead() throws Exception {
        final String expected = """
                a\tc\tk\tn
                -2105201404\tB\t1970-01-01T00:00:01.000000Z\tGHWVDKFL
                -1966408995\t\t1970-01-01T00:00:01.000000Z\tBZXIOVIKJSMSS
                -1715058769\tE\t1970-01-01T00:00:01.000000Z\tQEHBHFOWL
                -1470806499\t\t1970-01-01T00:00:01.000000Z\t
                -1204245663\tJ\t1970-01-01T00:00:01.000000Z\tPKRGIIHYHBOQMY
                -1182156192\t\t1970-01-01T00:00:01.000000Z\tGLUOHNZHZS
                -1148479920\tJ\t1970-01-01T00:00:01.000000Z\tPSWHYRXPEH
                -938514914\tX\t1970-01-01T00:00:01.000000Z\tBEOUOJSHRUEDRQQ
                -514934130\tH\t1970-01-01T00:00:01.000000Z\t
                -235358133\tY\t1970-01-01T00:00:01.000000Z\tCXZOUICWEK
                -147343840\tD\t1970-01-01T00:00:01.000000Z\tOGIFOUSZMZVQEB
                116799613\tI\t1970-01-01T00:00:01.000000Z\tZEPIHVLTOVLJUML
                326010667\tS\t1970-01-01T00:00:01.000000Z\tRFBVTMHGOOZZVDZ
                410717394\tO\t1970-01-01T00:00:01.000000Z\tGETJR
                852921272\tC\t1970-01-01T00:00:01.000000Z\tLSUWDSWUGSHOLN
                1431775887\tC\t1970-01-01T00:00:01.000000Z\tEHNOMVELLKKHT
                1545253512\tX\t1970-01-01T00:00:01.000000Z\tSXUXIBBTGPGWFFY
                1743740444\tS\t1970-01-01T00:00:01.000000Z\tTKVVSJ
                1876812930\tV\t1970-01-01T00:00:01.000000Z\tSDOTSEDYYCTGQOLY
                1907911110\tE\t1970-01-01T00:00:01.000000Z\tPHRIPZIMNZ
                """;

        assertQuery("x order by k,a")
                .ddl("create table x as " +
                        "(" +
                        "select" +
                        " rnd_int() a," +
                        " rnd_str(1,1,2) c," +
                        " cast(1000000 as timestamp) k," +
                        " rnd_str(5,16,2) n" +
                        " from" +
                        " long_sequence(20)" +
                        ") timestamp(k) partition by NONE")
                .timestamp("k")
                .expectSize()
                .mutateWith("insert into x select * from (" +
                        "select" +
                        " 852921272," +
                        " 'J'," +
                        " cast(1000000 as timestamp) t," +
                        " 'APPC'" +
                        " from long_sequence(1)" +
                        ") timestamp(t)")
                .returns(expected, """
                        a\tc\tk\tn
                        -2105201404\tB\t1970-01-01T00:00:01.000000Z\tGHWVDKFL
                        -1966408995\t\t1970-01-01T00:00:01.000000Z\tBZXIOVIKJSMSS
                        -1715058769\tE\t1970-01-01T00:00:01.000000Z\tQEHBHFOWL
                        -1470806499\t\t1970-01-01T00:00:01.000000Z\t
                        -1204245663\tJ\t1970-01-01T00:00:01.000000Z\tPKRGIIHYHBOQMY
                        -1182156192\t\t1970-01-01T00:00:01.000000Z\tGLUOHNZHZS
                        -1148479920\tJ\t1970-01-01T00:00:01.000000Z\tPSWHYRXPEH
                        -938514914\tX\t1970-01-01T00:00:01.000000Z\tBEOUOJSHRUEDRQQ
                        -514934130\tH\t1970-01-01T00:00:01.000000Z\t
                        -235358133\tY\t1970-01-01T00:00:01.000000Z\tCXZOUICWEK
                        -147343840\tD\t1970-01-01T00:00:01.000000Z\tOGIFOUSZMZVQEB
                        116799613\tI\t1970-01-01T00:00:01.000000Z\tZEPIHVLTOVLJUML
                        326010667\tS\t1970-01-01T00:00:01.000000Z\tRFBVTMHGOOZZVDZ
                        410717394\tO\t1970-01-01T00:00:01.000000Z\tGETJR
                        852921272\tC\t1970-01-01T00:00:01.000000Z\tLSUWDSWUGSHOLN
                        852921272\tJ\t1970-01-01T00:00:01.000000Z\tAPPC
                        1431775887\tC\t1970-01-01T00:00:01.000000Z\tEHNOMVELLKKHT
                        1545253512\tX\t1970-01-01T00:00:01.000000Z\tSXUXIBBTGPGWFFY
                        1743740444\tS\t1970-01-01T00:00:01.000000Z\tTKVVSJ
                        1876812930\tV\t1970-01-01T00:00:01.000000Z\tSDOTSEDYYCTGQOLY
                        1907911110\tE\t1970-01-01T00:00:01.000000Z\tPHRIPZIMNZ
                        """);
    }

    @Test
    public void testOrderByTwoStrings() throws Exception {
        final String expected = """
                a\tc\tk\tn
                -1182156192\t\t1970-01-01T04:43:20.000000Z\tGLUOHNZHZS
                -1966408995\t\t1970-01-01T02:30:00.000000Z\tBZXIOVIKJSMSS
                -1470806499\t\t1970-01-01T03:53:20.000000Z\t
                -2105201404\tB\t1970-01-01T04:10:00.000000Z\tGHWVDKFL
                852921272\tC\t1970-01-01T02:13:20.000000Z\tLSUWDSWUGSHOLN
                1431775887\tC\t1970-01-01T05:16:40.000000Z\tEHNOMVELLKKHT
                -147343840\tD\t1970-01-01T05:00:00.000000Z\tOGIFOUSZMZVQEB
                -1715058769\tE\t1970-01-01T00:33:20.000000Z\tQEHBHFOWL
                1907911110\tE\t1970-01-01T03:36:40.000000Z\tPHRIPZIMNZ
                -514934130\tH\t1970-01-01T03:20:00.000000Z\t
                116799613\tI\t1970-01-01T03:03:20.000000Z\tZEPIHVLTOVLJUML
                -1148479920\tJ\t1970-01-01T00:00:00.000000Z\tPSWHYRXPEH
                -1204245663\tJ\t1970-01-01T04:26:40.000000Z\tPKRGIIHYHBOQMY
                410717394\tO\t1970-01-01T01:06:40.000000Z\tGETJR
                1743740444\tS\t1970-01-01T02:46:40.000000Z\tTKVVSJ
                326010667\tS\t1970-01-01T01:23:20.000000Z\tRFBVTMHGOOZZVDZ
                1876812930\tV\t1970-01-01T01:56:40.000000Z\tSDOTSEDYYCTGQOLY
                1545253512\tX\t1970-01-01T00:16:40.000000Z\tSXUXIBBTGPGWFFY
                -938514914\tX\t1970-01-01T00:50:00.000000Z\tBEOUOJSHRUEDRQQ
                -235358133\tY\t1970-01-01T01:40:00.000000Z\tCXZOUICWEK
                """;

        assertQuery("x order by c,n desc")
                .ddl("create table x as " +
                        "(" +
                        "select" +
                        " rnd_int() a," +
                        " rnd_str(1,1,2) c," +
                        " timestamp_sequence(0, 1000000000) k," +
                        " rnd_str(5,16,2) n" +
                        " from" +
                        " long_sequence(20)" +
                        ") timestamp(k) partition by NONE")
                .expectSize()
                .mutateWith("insert into x select * from (" +
                        "select" +
                        " rnd_int()," +
                        " 'J'," +
                        " to_timestamp('1971', 'yyyy') t," +
                        " 'ZZCC'" +
                        " from long_sequence(1)" +
                        ") timestamp(t)")
                .returns(expected, """
                        a\tc\tk\tn
                        -1182156192\t\t1970-01-01T04:43:20.000000Z\tGLUOHNZHZS
                        -1966408995\t\t1970-01-01T02:30:00.000000Z\tBZXIOVIKJSMSS
                        -1470806499\t\t1970-01-01T03:53:20.000000Z\t
                        -2105201404\tB\t1970-01-01T04:10:00.000000Z\tGHWVDKFL
                        852921272\tC\t1970-01-01T02:13:20.000000Z\tLSUWDSWUGSHOLN
                        1431775887\tC\t1970-01-01T05:16:40.000000Z\tEHNOMVELLKKHT
                        -147343840\tD\t1970-01-01T05:00:00.000000Z\tOGIFOUSZMZVQEB
                        -1715058769\tE\t1970-01-01T00:33:20.000000Z\tQEHBHFOWL
                        1907911110\tE\t1970-01-01T03:36:40.000000Z\tPHRIPZIMNZ
                        -514934130\tH\t1970-01-01T03:20:00.000000Z\t
                        116799613\tI\t1970-01-01T03:03:20.000000Z\tZEPIHVLTOVLJUML
                        1570930196\tJ\t1971-01-01T00:00:00.000000Z\tZZCC
                        -1148479920\tJ\t1970-01-01T00:00:00.000000Z\tPSWHYRXPEH
                        -1204245663\tJ\t1970-01-01T04:26:40.000000Z\tPKRGIIHYHBOQMY
                        410717394\tO\t1970-01-01T01:06:40.000000Z\tGETJR
                        1743740444\tS\t1970-01-01T02:46:40.000000Z\tTKVVSJ
                        326010667\tS\t1970-01-01T01:23:20.000000Z\tRFBVTMHGOOZZVDZ
                        1876812930\tV\t1970-01-01T01:56:40.000000Z\tSDOTSEDYYCTGQOLY
                        1545253512\tX\t1970-01-01T00:16:40.000000Z\tSXUXIBBTGPGWFFY
                        -938514914\tX\t1970-01-01T00:50:00.000000Z\tBEOUOJSHRUEDRQQ
                        -235358133\tY\t1970-01-01T01:40:00.000000Z\tCXZOUICWEK
                        """);
    }

    @Test
    public void testOrderByUnsupportedType() throws Exception {
        assertQuery("x order by a,m,n")
                .ddl("create table x as " +
                        "(" +
                        "select" +
                        " rnd_int() a," +
                        " rnd_boolean() b," +
                        " rnd_str(1,1,2) c," +
                        " rnd_double(2) d," +
                        " rnd_float(2) e," +
                        " rnd_short(10,1024) f," +
                        " rnd_date(to_date('2015', 'yyyy'), to_date('2016', 'yyyy'), 2) g," +
                        " rnd_symbol(4,4,4,2) i," +
                        " rnd_long() j," +
                        " timestamp_sequence(0, 1000000000) k," +
                        " rnd_byte(2,50) l," +
                        " rnd_bin(10, 20, 2) m," +
                        " rnd_str(5,16,2) n" +
                        " from" +
                        " long_sequence(20)" +
                        ") timestamp(k) partition by NONE")
                .fails(13, "BINARY is not a supported type in ORDER BY clause");
    }

    @Test
    public void testOrderChar() throws Exception {
        assertQuery("select * from x order by a")
                .ddl("create table x as " +
                        "(" +
                        "select" +
                        " rnd_char() a" +
                        " from" +
                        " long_sequence(20)" +
                        ")")
                .expectSize()
                .mutateWith("insert into x select * from (" +
                        "select" +
                        " rnd_char()" +
                        " from" +
                        " long_sequence(5)" +
                        ")")
                .returns("""
                        a
                        C
                        E
                        G
                        H
                        H
                        J
                        N
                        P
                        P
                        R
                        R
                        S
                        T
                        V
                        W
                        W
                        X
                        X
                        Y
                        Z
                        """, """
                        a
                        C
                        E
                        G
                        H
                        H
                        I
                        J
                        N
                        P
                        P
                        R
                        R
                        S
                        S
                        T
                        U
                        V
                        W
                        W
                        X
                        X
                        X
                        X
                        Y
                        Z
                        """);
    }

    @Test
    public void testOrderUsingIndexAndInterval() throws Exception {
        final String expected = """
                a\tb\tk
                11.427984775756228\t\t1970-01-01T00:00:00.000000Z
                87.99634725391621\t\t1970-01-05T15:06:40.000000Z
                32.881769076795045\t\t1970-01-06T18:53:20.000000Z
                57.93466326862211\t\t1970-01-10T06:13:20.000000Z
                26.922103479744898\t\t1970-01-13T17:33:20.000000Z
                52.98405941762054\t\t1970-01-14T21:20:00.000000Z
                97.5019885372507\t\t1970-01-17T04:53:20.000000Z
                80.01121139739173\t\t1970-01-19T12:26:40.000000Z
                92.050039469858\t\t1970-01-20T16:13:20.000000Z
                45.6344569609078\t\t1970-01-21T20:00:00.000000Z
                40.455469747939254\t\t1970-01-22T23:46:40.000000Z
                97.71103146051203\tHYRX\t1970-01-07T22:40:00.000000Z
                12.026122412833129\tHYRX\t1970-01-11T10:00:00.000000Z
                70.94360487171201\tPEHN\t1970-01-04T11:20:00.000000Z
                81.46807944500559\tPEHN\t1970-01-09T02:26:40.000000Z
                84.45258177211063\tPEHN\t1970-01-16T01:06:40.000000Z
                49.00510449885239\tPEHN\t1970-01-18T08:40:00.000000Z
                23.90529010846525\tRXGZ\t1970-01-03T07:33:20.000000Z
                42.17768841969397\tVTJW\t1970-01-02T03:46:40.000000Z
                48.820511018586934\tVTJW\t1970-01-12T13:46:40.000000Z
                """;

        assertQuery("x where k IN '1970-01' order by b asc")
                .ddl("create table x as " +
                        "(" +
                        "select" +
                        " rnd_double(0)*100 a," +
                        " rnd_symbol(5,4,4,1) b," +
                        " timestamp_sequence(0, 100000000000) k" +
                        " from" +
                        " long_sequence(20)" +
                        "),index(b) timestamp(k) partition by MONTH")
                .mutateWith("insert into x select * from (" +
                        "select" +
                        " rnd_double(0)*100," +
                        " 'ABC'," +
                        " to_timestamp('1970-01-24', 'yyyy-MM-dd') t" +
                        " from long_sequence(1)" +
                        ") timestamp(t)")
                .returns(expected, """
                        a\tb\tk
                        11.427984775756228\t\t1970-01-01T00:00:00.000000Z
                        87.99634725391621\t\t1970-01-05T15:06:40.000000Z
                        32.881769076795045\t\t1970-01-06T18:53:20.000000Z
                        57.93466326862211\t\t1970-01-10T06:13:20.000000Z
                        26.922103479744898\t\t1970-01-13T17:33:20.000000Z
                        52.98405941762054\t\t1970-01-14T21:20:00.000000Z
                        97.5019885372507\t\t1970-01-17T04:53:20.000000Z
                        80.01121139739173\t\t1970-01-19T12:26:40.000000Z
                        92.050039469858\t\t1970-01-20T16:13:20.000000Z
                        45.6344569609078\t\t1970-01-21T20:00:00.000000Z
                        40.455469747939254\t\t1970-01-22T23:46:40.000000Z
                        56.594291398612405\tABC\t1970-01-24T00:00:00.000000Z
                        97.71103146051203\tHYRX\t1970-01-07T22:40:00.000000Z
                        12.026122412833129\tHYRX\t1970-01-11T10:00:00.000000Z
                        70.94360487171201\tPEHN\t1970-01-04T11:20:00.000000Z
                        81.46807944500559\tPEHN\t1970-01-09T02:26:40.000000Z
                        84.45258177211063\tPEHN\t1970-01-16T01:06:40.000000Z
                        49.00510449885239\tPEHN\t1970-01-18T08:40:00.000000Z
                        23.90529010846525\tRXGZ\t1970-01-03T07:33:20.000000Z
                        42.17768841969397\tVTJW\t1970-01-02T03:46:40.000000Z
                        48.820511018586934\tVTJW\t1970-01-12T13:46:40.000000Z
                        """);
    }

    @Test
    public void testOrderUsingIndexAndIntervalDesc() throws Exception {
        final String expected = """
                a\tb\tk
                42.17768841969397\tVTJW\t1970-01-02T03:46:40.000000Z
                48.820511018586934\tVTJW\t1970-01-12T13:46:40.000000Z
                23.90529010846525\tRXGZ\t1970-01-03T07:33:20.000000Z
                70.94360487171201\tPEHN\t1970-01-04T11:20:00.000000Z
                81.46807944500559\tPEHN\t1970-01-09T02:26:40.000000Z
                84.45258177211063\tPEHN\t1970-01-16T01:06:40.000000Z
                49.00510449885239\tPEHN\t1970-01-18T08:40:00.000000Z
                97.71103146051203\tHYRX\t1970-01-07T22:40:00.000000Z
                12.026122412833129\tHYRX\t1970-01-11T10:00:00.000000Z
                11.427984775756228\t\t1970-01-01T00:00:00.000000Z
                87.99634725391621\t\t1970-01-05T15:06:40.000000Z
                32.881769076795045\t\t1970-01-06T18:53:20.000000Z
                57.93466326862211\t\t1970-01-10T06:13:20.000000Z
                26.922103479744898\t\t1970-01-13T17:33:20.000000Z
                52.98405941762054\t\t1970-01-14T21:20:00.000000Z
                97.5019885372507\t\t1970-01-17T04:53:20.000000Z
                80.01121139739173\t\t1970-01-19T12:26:40.000000Z
                92.050039469858\t\t1970-01-20T16:13:20.000000Z
                45.6344569609078\t\t1970-01-21T20:00:00.000000Z
                40.455469747939254\t\t1970-01-22T23:46:40.000000Z
                """;

        assertQuery("x where k IN '1970-01' order by b desc")
                .ddl("create table x as " +
                        "(" +
                        "select" +
                        " rnd_double(0)*100 a," +
                        " rnd_symbol(5,4,4,1) b," +
                        " timestamp_sequence(0, 100000000000) k" +
                        " from" +
                        " long_sequence(20)" +
                        "),index(b) timestamp(k) partition by MONTH")
                .mutateWith("insert into x select * from (" +
                        "select" +
                        " rnd_double(0)*100," +
                        " 'ABC'," +
                        " to_timestamp('1970-01-24', 'yyyy-MM-dd') t" +
                        " from long_sequence(1)" +
                        ") timestamp(t)")
                .returns(expected, """
                        a\tb\tk
                        42.17768841969397\tVTJW\t1970-01-02T03:46:40.000000Z
                        48.820511018586934\tVTJW\t1970-01-12T13:46:40.000000Z
                        23.90529010846525\tRXGZ\t1970-01-03T07:33:20.000000Z
                        70.94360487171201\tPEHN\t1970-01-04T11:20:00.000000Z
                        81.46807944500559\tPEHN\t1970-01-09T02:26:40.000000Z
                        84.45258177211063\tPEHN\t1970-01-16T01:06:40.000000Z
                        49.00510449885239\tPEHN\t1970-01-18T08:40:00.000000Z
                        97.71103146051203\tHYRX\t1970-01-07T22:40:00.000000Z
                        12.026122412833129\tHYRX\t1970-01-11T10:00:00.000000Z
                        56.594291398612405\tABC\t1970-01-24T00:00:00.000000Z
                        11.427984775756228\t\t1970-01-01T00:00:00.000000Z
                        87.99634725391621\t\t1970-01-05T15:06:40.000000Z
                        32.881769076795045\t\t1970-01-06T18:53:20.000000Z
                        57.93466326862211\t\t1970-01-10T06:13:20.000000Z
                        26.922103479744898\t\t1970-01-13T17:33:20.000000Z
                        52.98405941762054\t\t1970-01-14T21:20:00.000000Z
                        97.5019885372507\t\t1970-01-17T04:53:20.000000Z
                        80.01121139739173\t\t1970-01-19T12:26:40.000000Z
                        92.050039469858\t\t1970-01-20T16:13:20.000000Z
                        45.6344569609078\t\t1970-01-21T20:00:00.000000Z
                        40.455469747939254\t\t1970-01-22T23:46:40.000000Z
                        """);
    }

    @Test
    public void testOrderUsingIndexAndIntervalTimestampDesc() throws Exception {
        final String expected = """
                a\tb\tk
                40.455469747939254\t\t1970-01-22T23:46:40.000000Z
                45.6344569609078\t\t1970-01-21T20:00:00.000000Z
                92.050039469858\t\t1970-01-20T16:13:20.000000Z
                80.01121139739173\t\t1970-01-19T12:26:40.000000Z
                97.5019885372507\t\t1970-01-17T04:53:20.000000Z
                52.98405941762054\t\t1970-01-14T21:20:00.000000Z
                26.922103479744898\t\t1970-01-13T17:33:20.000000Z
                57.93466326862211\t\t1970-01-10T06:13:20.000000Z
                32.881769076795045\t\t1970-01-06T18:53:20.000000Z
                87.99634725391621\t\t1970-01-05T15:06:40.000000Z
                11.427984775756228\t\t1970-01-01T00:00:00.000000Z
                12.026122412833129\tHYRX\t1970-01-11T10:00:00.000000Z
                97.71103146051203\tHYRX\t1970-01-07T22:40:00.000000Z
                49.00510449885239\tPEHN\t1970-01-18T08:40:00.000000Z
                84.45258177211063\tPEHN\t1970-01-16T01:06:40.000000Z
                81.46807944500559\tPEHN\t1970-01-09T02:26:40.000000Z
                70.94360487171201\tPEHN\t1970-01-04T11:20:00.000000Z
                23.90529010846525\tRXGZ\t1970-01-03T07:33:20.000000Z
                48.820511018586934\tVTJW\t1970-01-12T13:46:40.000000Z
                42.17768841969397\tVTJW\t1970-01-02T03:46:40.000000Z
                """;

        assertQuery("x where k IN '1970-01' order by b, k desc")
                .ddl("create table x as " +
                        "(" +
                        "select" +
                        " rnd_double(0)*100 a," +
                        " rnd_symbol(5,4,4,1) b," +
                        " timestamp_sequence(0, 100000000000) k" +
                        " from long_sequence(20)" +
                        "),index(b) timestamp(k) partition by MONTH")
                .mutateWith("insert into x select * from (" +
                        "select" +
                        " rnd_double(0)*100," +
                        " 'ABC'," +
                        " to_timestamp('1970-01-24', 'yyyy-MM-dd') t" +
                        " from long_sequence(1)" +
                        ") timestamp(t)")
                .returns(expected, """
                        a\tb\tk
                        40.455469747939254\t\t1970-01-22T23:46:40.000000Z
                        45.6344569609078\t\t1970-01-21T20:00:00.000000Z
                        92.050039469858\t\t1970-01-20T16:13:20.000000Z
                        80.01121139739173\t\t1970-01-19T12:26:40.000000Z
                        97.5019885372507\t\t1970-01-17T04:53:20.000000Z
                        52.98405941762054\t\t1970-01-14T21:20:00.000000Z
                        26.922103479744898\t\t1970-01-13T17:33:20.000000Z
                        57.93466326862211\t\t1970-01-10T06:13:20.000000Z
                        32.881769076795045\t\t1970-01-06T18:53:20.000000Z
                        87.99634725391621\t\t1970-01-05T15:06:40.000000Z
                        11.427984775756228\t\t1970-01-01T00:00:00.000000Z
                        56.594291398612405\tABC\t1970-01-24T00:00:00.000000Z
                        12.026122412833129\tHYRX\t1970-01-11T10:00:00.000000Z
                        97.71103146051203\tHYRX\t1970-01-07T22:40:00.000000Z
                        49.00510449885239\tPEHN\t1970-01-18T08:40:00.000000Z
                        84.45258177211063\tPEHN\t1970-01-16T01:06:40.000000Z
                        81.46807944500559\tPEHN\t1970-01-09T02:26:40.000000Z
                        70.94360487171201\tPEHN\t1970-01-04T11:20:00.000000Z
                        23.90529010846525\tRXGZ\t1970-01-03T07:33:20.000000Z
                        48.820511018586934\tVTJW\t1970-01-12T13:46:40.000000Z
                        42.17768841969397\tVTJW\t1970-01-02T03:46:40.000000Z
                        """);
    }

    @Test
    public void testOrderUsingIndexIntervalTooWide() throws Exception {
        final String expected = """
                a\tb\tk
                42.17768841969397\tVTJW\t1970-01-02T03:46:40.000000Z
                48.820511018586934\tVTJW\t1970-01-12T13:46:40.000000Z
                23.90529010846525\tRXGZ\t1970-01-03T07:33:20.000000Z
                70.94360487171201\tPEHN\t1970-01-04T11:20:00.000000Z
                81.46807944500559\tPEHN\t1970-01-09T02:26:40.000000Z
                84.45258177211063\tPEHN\t1970-01-16T01:06:40.000000Z
                49.00510449885239\tPEHN\t1970-01-18T08:40:00.000000Z
                97.71103146051203\tHYRX\t1970-01-07T22:40:00.000000Z
                12.026122412833129\tHYRX\t1970-01-11T10:00:00.000000Z
                11.427984775756228\t\t1970-01-01T00:00:00.000000Z
                87.99634725391621\t\t1970-01-05T15:06:40.000000Z
                32.881769076795045\t\t1970-01-06T18:53:20.000000Z
                57.93466326862211\t\t1970-01-10T06:13:20.000000Z
                26.922103479744898\t\t1970-01-13T17:33:20.000000Z
                52.98405941762054\t\t1970-01-14T21:20:00.000000Z
                97.5019885372507\t\t1970-01-17T04:53:20.000000Z
                80.01121139739173\t\t1970-01-19T12:26:40.000000Z
                92.050039469858\t\t1970-01-20T16:13:20.000000Z
                45.6344569609078\t\t1970-01-21T20:00:00.000000Z
                40.455469747939254\t\t1970-01-22T23:46:40.000000Z
                """;

        assertQuery("x where k IN '1970-01' order by b desc, k")
                .ddl("create table x as " +
                        "(" +
                        "select" +
                        " rnd_double(0)*100 a," +
                        " rnd_symbol(5,4,4,1) b," +
                        " timestamp_sequence(0, 100000000000) k" +
                        " from" +
                        " long_sequence(20)" +
                        "),index(b) timestamp(k) partition by DAY")
                .mutateWith("insert into x select * from (" +
                        "select" +
                        " rnd_double(0)*100," +
                        " 'ABC'," +
                        " to_timestamp('1970-01-24', 'yyyy-MM-dd') t" +
                        " from long_sequence(1)" +
                        ") timestamp(t)")
                .returns(expected, """
                        a\tb\tk
                        42.17768841969397\tVTJW\t1970-01-02T03:46:40.000000Z
                        48.820511018586934\tVTJW\t1970-01-12T13:46:40.000000Z
                        23.90529010846525\tRXGZ\t1970-01-03T07:33:20.000000Z
                        70.94360487171201\tPEHN\t1970-01-04T11:20:00.000000Z
                        81.46807944500559\tPEHN\t1970-01-09T02:26:40.000000Z
                        84.45258177211063\tPEHN\t1970-01-16T01:06:40.000000Z
                        49.00510449885239\tPEHN\t1970-01-18T08:40:00.000000Z
                        97.71103146051203\tHYRX\t1970-01-07T22:40:00.000000Z
                        12.026122412833129\tHYRX\t1970-01-11T10:00:00.000000Z
                        56.594291398612405\tABC\t1970-01-24T00:00:00.000000Z
                        11.427984775756228\t\t1970-01-01T00:00:00.000000Z
                        87.99634725391621\t\t1970-01-05T15:06:40.000000Z
                        32.881769076795045\t\t1970-01-06T18:53:20.000000Z
                        57.93466326862211\t\t1970-01-10T06:13:20.000000Z
                        26.922103479744898\t\t1970-01-13T17:33:20.000000Z
                        52.98405941762054\t\t1970-01-14T21:20:00.000000Z
                        97.5019885372507\t\t1970-01-17T04:53:20.000000Z
                        80.01121139739173\t\t1970-01-19T12:26:40.000000Z
                        92.050039469858\t\t1970-01-20T16:13:20.000000Z
                        45.6344569609078\t\t1970-01-21T20:00:00.000000Z
                        40.455469747939254\t\t1970-01-22T23:46:40.000000Z
                        """);
    }

    @Test
    public void testParallelFilterNullPointerExceptionCase1() throws Exception {
        String ddl = """
                CREATE TABLE foo (
                a timestamp,
                b symbol,
                c int,
                d int,
                e varchar,
                f long,
                g timestamp,
                h timestamp,
                i double
                ) timestamp(a) partition by day wal""";

        String query = """
                WITH raw AS (
                    SELECT b, c, d, e, f, g, h, a, i FROM foo
                    WHERE a >= dateadd('y', -1, '2024-10-23T00:00:00Z') AND b != ''
                ), summary AS (
                SELECT
                    b,
                    c,
                    d,
                    e,
                    f,
                    g,
                    h,
                    a,
                    MAX(i) j
                FROM raw
                )
                SELECT * FROM summary;""";

        assertQuery(query)
                .ddl(ddl)
                .timestamp("")
                .noRandomAccess()
                .returns("b\tc\td\te\tf\tg\th\ta\tj\n");
        assertQuery(query)
                .noLeakCheck()
                .withBatchPlan("""
                        ------------------------------------------
                        | Id | Operation       | Table | Workers |
                        ------------------------------------------
                        |  0 | Stream Group By |       |       1 |
                        |* 1 | └─Interval Scan | foo   |       1 |
                        ------------------------------------------
                        
                          0 - keys: [b, c, d, e, f, g, h, a]
                              values: [max(i) AS j]
                          1 - intervals: a in [2023-10-23, +inf)
                              filter: b != ''
                        """)
                .assertsPlan("""
                        Async Stream Group By workers: 1
                          segmentKey: a
                          keys: [b,c,d,e,f,g,h,a]
                          values: [max(i)]
                          filter: b!=''
                            PageFrame
                                Row forward scan
                                Interval forward scan on: foo
                                  intervals: [("2023-10-23T00:00:00.000000Z","MAX")]
                        """);
    }

    @Test
    public void testParallelFilterNullPointerExceptionCase2() throws Exception {
        String ddl = """
                CREATE TABLE foo (
                a timestamp,
                b symbol,
                c int,
                d int,
                e varchar,
                f long,
                g timestamp,
                h timestamp,
                i double
                ) timestamp(a) partition by day wal""";

        String query = """
                WITH raw AS (
                    SELECT b, c, d, e, f, g, h, a, i FROM foo
                    WHERE a >= dateadd('y', -1, '2024-10-23T00:00:00Z') AND b != ''
                ), summary AS (
                SELECT
                    b,
                    c,
                    d,
                    e,
                    f,
                    g,
                    h,
                    a,
                    MAX(i) j
                FROM raw
                )
                SELECT * FROM summary;""";

        assertQuery(query)
                .ddl(ddl)
                .timestamp("")
                .noRandomAccess()
                .returns("b\tc\td\te\tf\tg\th\ta\tj\n");
        assertQuery(query)
                .noLeakCheck()
                .withBatchPlan("""
                        ------------------------------------------
                        | Id | Operation       | Table | Workers |
                        ------------------------------------------
                        |  0 | Stream Group By |       |       1 |
                        |* 1 | └─Interval Scan | foo   |       1 |
                        ------------------------------------------
                        
                          0 - keys: [b, c, d, e, f, g, h, a]
                              values: [max(i) AS j]
                          1 - intervals: a in [2023-10-23, +inf)
                              filter: b != ''
                        """)
                .assertsPlan("""
                        Async Stream Group By workers: 1
                          segmentKey: a
                          keys: [b,c,d,e,f,g,h,a]
                          values: [max(i)]
                          filter: b!=''
                            PageFrame
                                Row forward scan
                                Interval forward scan on: foo
                                  intervals: [("2023-10-23T00:00:00.000000Z","MAX")]
                        """);
    }

    @Test
    public void testParallelFilterNullPointerExceptionCase3() throws Exception {
        String ddl = """
                CREATE TABLE foo (
                a timestamp,
                b symbol,
                c int,
                d int,
                e varchar,
                f long,
                g timestamp,
                h timestamp,
                i double
                ) timestamp(a) partition by day wal""";

        String query = """
                WITH raw AS (
                    SELECT b, c, d, e, f, g, h, a, i FROM foo
                    WHERE a >= dateadd('y', -1, now()) AND b != ''
                ), summary AS (
                SELECT
                    b,
                    c,
                    d,
                    e,
                    f,
                    g,
                    h,
                    a,
                    MAX(i) j
                FROM raw
                )
                SELECT * FROM summary;""";

        assertQuery(query)
                .ddl(ddl)
                .timestamp("")
                .noRandomAccess()
                .returns("b\tc\td\te\tf\tg\th\ta\tj\n");
    }

    @Test
    public void testRecordJoinExpansion() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table x(a int)");
            assertQuery("select pg_catalog.pg_class() x, (pg_catalog.pg_class()).relnamespace from long_sequence(2)")
                    .noLeakCheck()
                    .noRandomAccess()
                    .returns("""
                            x1\tcolumn
                            \t11
                            \t2200
                            \t11
                            \t2200
                            """);
        });
    }

    @Test
    public void testResolveUnionOrderByPositionInJoinModel() throws Exception {
        execute("create table t1 (id symbol, value double, timestamp timestamp) timestamp(timestamp)");
        execute("create table t2 (id symbol, value double, value_max double, timestamp timestamp) timestamp(timestamp)");
        execute("insert into t1 (id, value, timestamp) values ('id1', 2, '2024-12-26T14:30:00Z');\n");
        execute("insert into t2 (id, value, value_max, timestamp) values ('id2', 1, 10, '2024-12-26T14:30:00Z');\n");
        assertQuery("with base as ( select max(value) as val, timestamp from t1 sample by 1m " +
                "UNION select max(value) as val, timestamp from t2 sample by 1m ), " +
                "sub as ( select min(value) as val, timestamp from t1 sample by 1m " +
                "UNION select min(value) as val, timestamp from t2 sample by 1m ) " +
                "select (base.val - sub.val) as delta, base.timestamp from base join sub on timestamp;")
                .noRandomAccess()
                .noLeakCheck()
                .returns("""
                        delta\ttimestamp
                        0.0\t2024-12-26T14:30:00.000000Z
                        1.0\t2024-12-26T14:30:00.000000Z
                        -1.0\t2024-12-26T14:30:00.000000Z
                        0.0\t2024-12-26T14:30:00.000000Z
                        """);
    }

    @Test
    public void testSampleByFillLinearEmptyCursor() throws Exception {
        assertQuery("select b, sum(a), k from x where b = 'ZZZ' sample by 3h fill(linear) align to first observation order by k,b")
                .ddl("create table x as " +
                        "(" +
                        "select" +
                        " rnd_double(0)*100 a," +
                        " rnd_str(3,3,2) b," +
                        " timestamp_sequence(172800000000, 3600000000) k" +
                        " from" +
                        " long_sequence(20)" +
                        ") timestamp(k) partition by NONE")
                .timestamp("k")
                .expectSize()
                .returns("b\tsum\tk\n");

        assertQuery("select b, sum(a), k from x where b = 'ZZZ' sample by 3h fill(linear) align to calendar order by k,b")
                .timestamp("k")
                .expectSize()
                .returns("b\tsum\tk\n");
    }

    @Test
    public void testSampleByFillNoneEmptyCursor() throws Exception {
        assertMemoryLeak(() -> {
            assertQuery("select b, sum(a), k from x where b = 'ZZZ' sample by 3h fill(none) align to first observation order by k,b")
                    .ddl("create table x as " +
                            "(" +
                            "select" +
                            " rnd_double(0)*100 a," +
                            " rnd_str(3,3,2) b," +
                            " timestamp_sequence(172800000000, 3600000000) k" +
                            " from" +
                            " long_sequence(20)" +
                            ") timestamp(k) partition by NONE")
                    .timestamp("k")
                    .noLeakCheck()
                    .returns("b\tsum\tk\n");

            assertQuery("select b, sum(a), k from x where b = 'ZZZ' sample by 3h fill(none) align to calendar order by k,b")
                    .timestamp("k")
                    .noLeakCheck()
                    .returns("b\tsum\tk\n");
        });
    }

    @Test
    public void testSampleByFillNullEmptyCursor() throws Exception {
        assertMemoryLeak(() -> {
            assertQuery("select b, sum(a), k from x where b = 'ZZZ' sample by 3h fill(null) align to first observation order by k,b")
                    .ddl("create table x as " +
                            "(" +
                            "select" +
                            " rnd_double(0)*100 a," +
                            " rnd_str(3,3,2) b," +
                            " timestamp_sequence(172800000000, 3600000000) k" +
                            " from" +
                            " long_sequence(20)" +
                            ") timestamp(k) partition by NONE")
                    .timestamp("k")
                    .noLeakCheck()
                    .returns("b\tsum\tk\n");

            assertQuery("select b, sum(a), k from x where b = 'ZZZ' sample by 3h fill(null) align to calendar order by k,b")
                    .timestamp("k")
                    .noLeakCheck()
                    .returns("b\tsum\tk\n");
        });
    }

    @Test
    public void testSampleByFillPrevEmptyCursor() throws Exception {
        assertMemoryLeak(() -> {
            assertQuery("select b, sum(a), k from x where b = 'ZZZ' sample by 3h fill(prev) align to first observation order by k,b")
                    .ddl("create table x as " +
                            "(" +
                            "select" +
                            " rnd_double(0)*100 a," +
                            " rnd_str(3,3,2) b," +
                            " timestamp_sequence(172800000000, 3600000000) k" +
                            " from" +
                            " long_sequence(20)" +
                            ") timestamp(k) partition by NONE")
                    .timestamp("k")
                    .noLeakCheck()
                    .returns("b\tsum\tk\n");

            assertQuery("select b, sum(a), k from x where b = 'ZZZ' sample by 3h fill(prev) align to calendar order by k,b")
                    .timestamp("k")
                    .noLeakCheck()
                    .returns("b\tsum\tk\n");
        });
    }

    @Test
    public void testSampleByFillValueEmptyCursor() throws Exception {
        assertMemoryLeak(() -> {
            assertQuery("select b, sum(a), k from x where b = 'ZZZ' sample by 3h fill(10.0) align to first observation order by k,b")
                    .ddl("create table x as " +
                            "(" +
                            "select" +
                            " rnd_double(0)*100 a," +
                            " rnd_str(3,3,2) b," +
                            " timestamp_sequence(172800000000, 3600000000) k" +
                            " from" +
                            " long_sequence(20)" +
                            ") timestamp(k) partition by NONE")
                    .timestamp("k")
                    .noLeakCheck()
                    .returns("b\tsum\tk\n");

            assertQuery("select b, sum(a), k from x where b = 'ZZZ' sample by 3h fill(10.0) align to calendar order by k,b")
                    .timestamp("k")
                    .noLeakCheck()
                    .returns("b\tsum\tk\n");
        });
    }

    @Test
    public void testSampleByOnTimestampOverriddenByOtherColumnAlias() throws Exception {
        assertMemoryLeak(() -> {
            assertQuery("select min(x), sym timestamp from test1 sample by 15s align to first observation order by min")
                    .ddl("create table test1 as (" +
                            "select rnd_symbol('A', 'B') sym, x, timestamp_sequence('2023-07-20', 1000000) timestamp " +
                            "from long_sequence(20)) " +
                            "timestamp(timestamp)")
                    .noLeakCheck()
                    .returns("""
                            min\ttimestamp
                            1\tA
                            3\tB
                            16\tA
                            18\tB
                            """);

            assertQuery("select min(x), sym timestamp from test1 sample by 15s align to calendar order by min")
                    .noLeakCheck()
                    .returns("""
                            min\ttimestamp
                            1\tA
                            3\tB
                            16\tA
                            18\tB
                            """);

            assertQuery("select min(x), sym timestamp from test1 sample by 15s align to first observation order by min")
                    .noLeakCheck()
                    .withBatchPlan("""
                            -------------------------------------------
                            | Id | Operation        | Table | Workers |
                            -------------------------------------------
                            |  0 | Sort             |       |       1 |
                            |  1 | └─Projection     |       |       1 |
                            |  2 |   └─Sample By    |       |       1 |
                            |  3 |     └─Table Scan | test1 |       1 |
                            -------------------------------------------
                            
                              0 - keys: [min]
                              1 - columns: [min, timestamp]
                              2 - stride: 15s
                                  keys: [sym AS timestamp]
                                  values: [min(x)]
                                  align: first observation
                            """)
                    .assertsPlan("""
                            Encode sort
                              keys: [min]
                                SelectedRecord
                                    Sample By
                                      keys: [timestamp]
                                      values: [min(x)]
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: test1
                            """);

            assertQuery("select min(x), sym timestamp from test1 sample by 15s align to calendar order by min")
                    .noLeakCheck()
                    .withBatchPlan("""
                            ----------------------------------------------
                            | Id | Operation           | Table | Workers |
                            ----------------------------------------------
                            |  0 | Sort                |       |       1 |
                            |  1 | └─Projection        |       |       1 |
                            |  2 |   └─Stream Group By |       |       1 |
                            |  3 |     └─Table Scan    | test1 |       1 |
                            ----------------------------------------------
                            
                              0 - keys: [min]
                              1 - columns: [min, timestamp]
                              2 - keys: [sym AS timestamp, timestamp_floor_utc('15s', timestamp, null, '00:00', null) AS timestamp1]
                                  values: [min(x)]
                            """)
                    .assertsPlan("""
                            Encode sort
                              keys: [min]
                                SelectedRecord
                                    Async Stream Group By workers: 1
                                      segmentKey: timestamp_floor_utc('15s',timestamp)
                                      keys: [timestamp,timestamp1]
                                      keyFunctions: [timestamp_floor_utc('15s',timestamp)]
                                      values: [min(x)]
                                        PageFrame
                                            Row forward scan
                                            Frame forward scan on: test1
                            """);

            assertQuery("select min(x), sym1 timestamp, sym2 timestamp0 from test2 sample by 15s align to first observation order by min")
                    .ddl("create table test2 as (" +
                            "select rnd_symbol('A', 'B') sym1, " +
                            "       rnd_symbol('B') sym2, " +
                            "       x, " +
                            "       timestamp_sequence('2023-07-20', 1000000) timestamp " +
                            "from long_sequence(20)) " +
                            "timestamp(timestamp)")
                    .noLeakCheck()
                    .returns("""
                            min\ttimestamp\ttimestamp0
                            1\tB\tB
                            2\tA\tB
                            16\tA\tB
                            17\tB\tB
                            """);

            assertQuery("select min(x), sym1 timestamp, sym2 timestamp0 from test2 sample by 15s align to calendar order by min")
                    .noLeakCheck()
                    .returns("""
                            min\ttimestamp\ttimestamp0
                            1\tB\tB
                            2\tA\tB
                            16\tA\tB
                            17\tB\tB
                            """);
        });
    }

    @Test
    public void testSelectColumns() throws Exception {
        assertQuery("select a,a1,b,c,d,e,f1,f,g,h,i,j,j1,k,l,m from x")
                .ddl("create table x as (" +
                        "select" +
                        "  rnd_int() a1," +
                        " rnd_int(0, 30, 2) a," +
                        " rnd_boolean() b," +
                        " rnd_str(3,3,2) c," +
                        " rnd_double(2) d," +
                        " rnd_float(2) e," +
                        " rnd_short(10,1024) f," +
                        " rnd_short() f1," +
                        " rnd_date(to_date('2015', 'yyyy'), to_date('2016', 'yyyy'), 2) g," +
                        " rnd_timestamp(to_timestamp('2015', 'yyyy'), to_timestamp('2016', 'yyyy'), 2) h," +
                        " rnd_symbol(4,4,4,2) i," +
                        " rnd_long(100,200,2) j," +
                        " rnd_long() j1," +
                        " timestamp_sequence(0, 1000000000) k," +
                        " rnd_byte(2,50) l," +
                        " rnd_bin(10, 20, 2) m" +
                        " from long_sequence(20)" +
                        ")  timestamp(k) partition by DAY")
                .timestamp("k")
                .expectSize()
                .returns("""
                        a\ta1\tb\tc\td\te\tf1\tf\tg\th\ti\tj\tj1\tk\tl\tm
                        null\t1569490116\tfalse\t\tnull\t0.7611029\t-1593\t428\t2015-04-04T16:34:47.226Z\t\t\t185\t7039584373105579285\t1970-01-01T00:00:00.000000Z\t4\t00000000 af 19 c4 95 94 36 53 49 b4 59 7e
                        10\t1253890363\tfalse\tXYS\t0.1911234617573182\t0.5793466\t-1379\t881\t\t2015-03-04T23:08:35.722465Z\tHYRX\t188\t-4986232506486815364\t1970-01-01T00:16:40.000000Z\t50\t00000000 42 fc 31 79 5f 8b 81 2b 93 4d 1a 8e 78 b5
                        27\t-1819240775\ttrue\tGOO\t0.04142812470232493\t0.92050034\t-9039\t97\t2015-08-25T03:15:07.653Z\t2015-12-06T09:41:30.297134Z\tHYRX\t109\t571924429013198086\t1970-01-01T00:33:20.000000Z\t21\t
                        18\t-1201923128\ttrue\tUVS\t0.7588175403454873\t0.57789475\t-4379\t480\t2015-12-16T09:15:02.086Z\t2015-05-31T18:12:45.686366Z\tCPSW\tnull\t-6161552193869048721\t1970-01-01T00:50:00.000000Z\t27\t00000000 28 c7 84 47 dc d2 85 7f a5 b8 7b 4a 9d 46
                        null\t865832060\ttrue\t\t0.14830552335848957\t0.9441659\t2508\t95\t\t2015-10-20T09:33:20.502524Z\t\tnull\t-3289070757475856942\t1970-01-01T01:06:40.000000Z\t40\t00000000 f2 3c ed 39 ac a8 3b a6 dc 3b 7d 2b e3 92 fe 69
                        00000010 38 e1
                        22\t1100812407\tfalse\tOVL\tnull\t0.7632615\t-17778\t698\t2015-09-13T09:55:17.815Z\t\tCPSW\t182\t-8757007522346766135\t1970-01-01T01:23:20.000000Z\t23\t
                        18\t1677463366\tfalse\tMNZ\t0.33747075654972813\t0.117853105\t18904\t533\t2015-05-13T23:13:05.262Z\t2015-05-10T00:20:17.926993Z\t\t175\t6351664568801157821\t1970-01-01T01:40:00.000000Z\t29\t00000000 5d d0 eb 67 44 a7 6a 71 34 e0 b0 e9 98 f7 67 62
                        00000010 28 60
                        4\t39497392\tfalse\tUOH\t0.029227696942726644\t0.17180288\t14242\t652\t\t2015-05-24T22:09:55.175991Z\tVTJW\t141\t3527911398466283309\t1970-01-01T01:56:40.000000Z\t9\t00000000 d9 6f 04 ab 27 47 8f 23 3f ae 7c 9f 77 04 e9 0c
                        00000010 ea 4e ea 8b
                        10\t1545963509\tfalse\tNWI\t0.11371841836123953\t0.062027454\t-29980\t356\t2015-09-12T14:33:11.105Z\t2015-08-06T04:51:01.526782Z\t\t168\t6380499796471875623\t1970-01-01T02:13:20.000000Z\t13\t00000000 54 52 d0 29 26 c5 aa da 18 ce 5f b2 8b 5c 54 90
                        4\t53462821\tfalse\tGOO\t0.05514933756198426\t0.11951214\t-6087\t115\t2015-08-09T19:28:14.249Z\t2015-09-20T01:50:37.694867Z\tCPSW\t145\t-7212878484370155026\t1970-01-01T02:30:00.000000Z\t46\t
                        30\t-2139296159\tfalse\t\t0.18586435581637295\t0.5637742\t21020\t299\t2015-12-30T22:10:50.759Z\t2015-01-19T15:54:44.696040Z\tHYRX\t105\t-3463832009795858033\t1970-01-01T02:46:40.000000Z\t38\t00000000 b8 07 b1 32 57 ff 9a ef 88 cb 4b
                        21\t-406528351\tfalse\tNLE\tnull\tnull\t21057\t968\t2015-10-17T07:20:26.881Z\t2015-06-02T13:00:45.180827Z\tPEHN\t102\t5360746485515325739\t1970-01-01T03:03:20.000000Z\t43\t
                        17\t415709351\tfalse\tGQZ\t0.49199001716312474\t0.6292086\t18605\t581\t2015-03-04T06:48:42.194Z\t2015-08-14T15:51:23.307152Z\tHYRX\t185\t-5611837907908424613\t1970-01-01T03:20:00.000000Z\t19\t00000000 20 e2 37 f2 64 43 84 55 a0 dd 44 11 e2 a3 24 4e
                        00000010 44 a8 0d fe
                        19\t-1387693529\ttrue\tMCG\t0.848083900630095\t0.4698648\t24206\t119\t2015-03-01T23:54:10.204Z\t2015-10-01T12:02:08.698373Z\t\t175\t3669882909701240516\t1970-01-01T03:36:40.000000Z\t12\t00000000 8f bb 2a 4b af 8f 89 df 35 8f da fe 33 98 80 85
                        00000010 20 53 3b 51
                        21\t346891421\tfalse\t\t0.933609514582851\t0.6379992\t15084\t405\t2015-10-12T05:36:54.066Z\t2015-11-16T05:48:57.958190Z\tPEHN\t196\t-9200716729349404576\t1970-01-01T03:53:20.000000Z\t43\t
                        27\t263487884\ttrue\tHZQ\t0.7039785408034679\t0.84612113\t31562\t834\t2015-08-04T00:55:25.323Z\t2015-07-25T18:26:42.499255Z\tHYRX\t128\t8196544381931602027\t1970-01-01T04:10:00.000000Z\t15\t00000000 71 76 bc 45 24 cd 13 00 7c fb 01 19 ca f2
                        9\t-1034870849\tfalse\tLSV\t0.6506604601705693\t0.7020445\t-838\t110\t2015-08-17T23:50:39.534Z\t2015-03-17T03:23:26.126568Z\tHYRX\tnull\t-6929866925584807039\t1970-01-01T04:26:40.000000Z\t4\t00000000 4b fb 2d 16 f3 89 a3 83 64 de
                        26\t1848218326\ttrue\tSUW\t0.8034049105590781\t0.044039965\t-3502\t854\t2015-04-04T20:55:02.116Z\t2015-11-23T07:46:10.570856Z\t\t145\t4290477379978201771\t1970-01-01T04:43:20.000000Z\t35\t00000000 6d 54 75 10 b3 4c 0e 8f f1 0c c5 60 b7 d1 5a
                        5\t-1496904948\ttrue\tDBZ\t0.2862717364877081\tnull\t5698\t764\t2015-02-06T02:49:54.147Z\t\t\tnull\t-3058745577013275321\t1970-01-01T05:00:00.000000Z\t19\t00000000 d4 ab be 30 fa 8d ac 3d 98 a0 ad 9a 5d
                        20\t856634079\ttrue\tRJU\t0.10820602386069589\t0.45646673\t13505\t669\t2015-11-14T15:19:19.390Z\t\tVTJW\t134\t-3700177025310488849\t1970-01-01T05:16:40.000000Z\t3\t00000000 f8 a1 46 87 28 92 a3 9b e3 cb c2 64 8a b0 35 d8
                        00000010 ab 3f a1 f5
                        """);
    }

    @Test
    public void testSelectColumnsSansTimestamp() throws Exception {
        assertQuery("select a,a1,b,c,d,e,f1,f,g,h,i,j,j1 from x")
                .ddl("create table x as (" +
                        "select" +
                        " rnd_int() a1," +
                        " rnd_int(0, 30, 2) a," +
                        " rnd_boolean() b," +
                        " rnd_str(3,3,2) c," +
                        " rnd_double(2) d," +
                        " rnd_float(2) e," +
                        " rnd_short(10,1024) f," +
                        " rnd_short() f1," +
                        " rnd_date(to_date('2015', 'yyyy'), to_date('2016', 'yyyy'), 2) g," +
                        " rnd_timestamp(to_timestamp('2015', 'yyyy'), to_timestamp('2016', 'yyyy'), 2) h," +
                        " rnd_symbol(4,4,4,2) i," +
                        " rnd_long(100,200,2) j," +
                        " rnd_long() j1," +
                        " timestamp_sequence(0, 1000000000) k," +
                        " rnd_byte(2,50) l," +
                        " rnd_bin(10, 20, 2) m" +
                        " from long_sequence(20)" +
                        ")  timestamp(k) partition by DAY")
                .expectSize()
                .returns("""
                        a\ta1\tb\tc\td\te\tf1\tf\tg\th\ti\tj\tj1
                        null\t1569490116\tfalse\t\tnull\t0.7611029\t-1593\t428\t2015-04-04T16:34:47.226Z\t\t\t185\t7039584373105579285
                        10\t1253890363\tfalse\tXYS\t0.1911234617573182\t0.5793466\t-1379\t881\t\t2015-03-04T23:08:35.722465Z\tHYRX\t188\t-4986232506486815364
                        27\t-1819240775\ttrue\tGOO\t0.04142812470232493\t0.92050034\t-9039\t97\t2015-08-25T03:15:07.653Z\t2015-12-06T09:41:30.297134Z\tHYRX\t109\t571924429013198086
                        18\t-1201923128\ttrue\tUVS\t0.7588175403454873\t0.57789475\t-4379\t480\t2015-12-16T09:15:02.086Z\t2015-05-31T18:12:45.686366Z\tCPSW\tnull\t-6161552193869048721
                        null\t865832060\ttrue\t\t0.14830552335848957\t0.9441659\t2508\t95\t\t2015-10-20T09:33:20.502524Z\t\tnull\t-3289070757475856942
                        22\t1100812407\tfalse\tOVL\tnull\t0.7632615\t-17778\t698\t2015-09-13T09:55:17.815Z\t\tCPSW\t182\t-8757007522346766135
                        18\t1677463366\tfalse\tMNZ\t0.33747075654972813\t0.117853105\t18904\t533\t2015-05-13T23:13:05.262Z\t2015-05-10T00:20:17.926993Z\t\t175\t6351664568801157821
                        4\t39497392\tfalse\tUOH\t0.029227696942726644\t0.17180288\t14242\t652\t\t2015-05-24T22:09:55.175991Z\tVTJW\t141\t3527911398466283309
                        10\t1545963509\tfalse\tNWI\t0.11371841836123953\t0.062027454\t-29980\t356\t2015-09-12T14:33:11.105Z\t2015-08-06T04:51:01.526782Z\t\t168\t6380499796471875623
                        4\t53462821\tfalse\tGOO\t0.05514933756198426\t0.11951214\t-6087\t115\t2015-08-09T19:28:14.249Z\t2015-09-20T01:50:37.694867Z\tCPSW\t145\t-7212878484370155026
                        30\t-2139296159\tfalse\t\t0.18586435581637295\t0.5637742\t21020\t299\t2015-12-30T22:10:50.759Z\t2015-01-19T15:54:44.696040Z\tHYRX\t105\t-3463832009795858033
                        21\t-406528351\tfalse\tNLE\tnull\tnull\t21057\t968\t2015-10-17T07:20:26.881Z\t2015-06-02T13:00:45.180827Z\tPEHN\t102\t5360746485515325739
                        17\t415709351\tfalse\tGQZ\t0.49199001716312474\t0.6292086\t18605\t581\t2015-03-04T06:48:42.194Z\t2015-08-14T15:51:23.307152Z\tHYRX\t185\t-5611837907908424613
                        19\t-1387693529\ttrue\tMCG\t0.848083900630095\t0.4698648\t24206\t119\t2015-03-01T23:54:10.204Z\t2015-10-01T12:02:08.698373Z\t\t175\t3669882909701240516
                        21\t346891421\tfalse\t\t0.933609514582851\t0.6379992\t15084\t405\t2015-10-12T05:36:54.066Z\t2015-11-16T05:48:57.958190Z\tPEHN\t196\t-9200716729349404576
                        27\t263487884\ttrue\tHZQ\t0.7039785408034679\t0.84612113\t31562\t834\t2015-08-04T00:55:25.323Z\t2015-07-25T18:26:42.499255Z\tHYRX\t128\t8196544381931602027
                        9\t-1034870849\tfalse\tLSV\t0.6506604601705693\t0.7020445\t-838\t110\t2015-08-17T23:50:39.534Z\t2015-03-17T03:23:26.126568Z\tHYRX\tnull\t-6929866925584807039
                        26\t1848218326\ttrue\tSUW\t0.8034049105590781\t0.044039965\t-3502\t854\t2015-04-04T20:55:02.116Z\t2015-11-23T07:46:10.570856Z\t\t145\t4290477379978201771
                        5\t-1496904948\ttrue\tDBZ\t0.2862717364877081\tnull\t5698\t764\t2015-02-06T02:49:54.147Z\t\t\tnull\t-3058745577013275321
                        20\t856634079\ttrue\tRJU\t0.10820602386069589\t0.45646673\t13505\t669\t2015-11-14T15:19:19.390Z\t\tVTJW\t134\t-3700177025310488849
                        """);
    }

    @Test
    public void testSelectDistinct() throws Exception {
        final String expected = """
                a
                0
                1
                2
                3
                4
                5
                6
                7
                8
                9
                """;

        assertQuery("select distinct a from x order by a")
                .ddl("create table x as " +
                        "(" +
                        "select" +
                        " abs(rnd_int())%10 a" +
                        " from" +
                        " long_sequence(20)" +
                        ")")
                .expectSize()
                .mutateWith("insert into x select * from (" +
                        "select" +
                        " abs(rnd_int())%10 a" +
                        " from long_sequence(1000000)" +
                        ") ")
                .returns(expected, expected);
    }

    @Test
    public void testSelectDistinctSymbol() throws Exception {
        final String expected = """
                a
                
                BHFOW
                CCXZ
                DZJMY
                EHNRX
                FBVTMH
                GETJ
                IBBTGP
                KGHVUV
                OOZZ
                OUOJS
                PDXYSB
                QULOF
                RUEDR
                SWHYRX
                SZSRY
                TJWC
                UICW
                WFFYUD
                YYQE
                ZSXU
                """;

        final String expected2 = """
                a
                
                BHFOW
                CCXZ
                CJFT
                DZJMY
                EHNRX
                FBVTMH
                GETJ
                HLDN
                IBBTGP
                IIB
                ILQP
                KGHVUV
                NDMRS
                OOZZ
                OUOJS
                PDXYSB
                QULOF
                ROGHY
                RUEDR
                SSCL
                SVNVD
                SWHYRX
                SZSRY
                TJWC
                UICW
                VZKE
                WFFYUD
                WNX
                YYQE
                ZSXU
                """;

        assertQuery("select distinct a from x order by a")
                .ddl("create table x as " +
                        "(" +
                        "select" +
                        " rnd_symbol(20,4,6,2) a" +
                        " from" +
                        " long_sequence(10000)" +
                        ")")
                .sizeMayVary()
                .mutateWith("insert into x select * from (" +
                        "select" +
                        " rnd_symbol(10,3,5,0) a" +
                        " from long_sequence(1000000)" +
                        ") ")
                .returns(expected, expected2);
    }

    @Test
    public void testSelectDistinctWithColumnAlias() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table my_table as (select x as id from long_sequence(1))");
            assertQuery("select distinct id as foo from my_table")
                    .noLeakCheck()
                    .columnType(0, ColumnType.LONG)
                    .expectSize()
                    .returns("""
                            foo
                            1
                            """);
        });
    }

    @Test
    public void testSelectDistinctWithColumnAliasAndTableFunction() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table my_table (id long)");
            assertQuery("select distinct x as foo from long_sequence(1)")
                    .noLeakCheck()
                    .columnType(0, ColumnType.LONG)
                    .noRandomAccess()
                    .returns("""
                            foo
                            1
                            """);
        });
    }

    @Test
    public void testSelectDistinctWithColumnAliasOnExplicitJoin() throws Exception {
        assertQuery("select distinct t1.id " +
                "from  tab t1 " +
                "join (select x as id from long_sequence(2)) t2 on (t1.id=t2.id) " +
                "order by id")
                .ddl("create table tab as (select x as id from long_sequence(3))")
                .expectSize()
                .returns("""
                        id
                        1
                        2
                        """);
    }

    @Test
    public void testSelectDistinctWithColumnAliasOnImplicitJoin() throws Exception {
        assertQuery("select distinct t1.id " +
                "from  tab t1, tab t2 " +
                "order by id")
                .ddl("create table tab as (select x as id from long_sequence(2))")
                .expectSize()
                .returns("""
                        id
                        1
                        2
                        """);
    }

    @Ignore("result order is currently dependent on stability of sorting method")
    // TODO: this is broken, the expected result order for "select * from tab" in the presence
    //  of repeated timestamps needs to be predefined and consistent, one of two alternatives:
    //  1.- most recent insert for a given timestamp first:
    //    "d2\tc1\t201.10000000000002\t2021-10-05T11:31:35.878000Z\n" +
    //    "d1\tc2\t102.10000000000001\t2021-10-05T11:31:35.878000Z\n" +
    //    "d1\tc1\t101.10000000000001\t2021-10-05T11:31:35.878000Z\n" +
    //    "d2\tc1\t201.2\t2021-10-05T12:31:35.878000Z\n" +
    //    "d1\tc2\t102.2\t2021-10-05T12:31:35.878000Z\n" +
    //    "d1\tc1\t101.2\t2021-10-05T12:31:35.878000Z\n" +
    //    "d2\tc1\t201.3\t2021-10-05T13:31:35.878000Z\n" +
    //    "d1\tc2\t102.30000000000001\t2021-10-05T13:31:35.878000Z\n" +
    //    "d1\tc1\t101.3\t2021-10-05T13:31:35.878000Z\n" +
    //    "d2\tc1\t201.4\t2021-10-05T14:31:35.878000Z\n" +
    //    "d1\tc2\t102.4\t2021-10-05T14:31:35.878000Z\n" +
    //    "d1\tc1\t101.4\t2021-10-05T14:31:35.878000Z\n" +
    //    "d1\tc2\t102.5\t2021-10-05T15:31:35.878000Z\n" +
    //    "d2\tc2\t401.1\t2021-10-06T11:31:35.878000Z\n" +
    //    "d2\tc1\t401.20000000000005\t2021-10-06T12:31:35.878000Z\n" +
    //    "d2\tc1\t111.7\t2021-10-06T15:31:35.878000Z\n"
    //  2.- least recent insert for a given timestamp first:
    //    "d1\tc1\t101.10000000000001\t2021-10-05T11:31:35.878000Z\n" +
    //    "d1\tc2\t102.10000000000001\t2021-10-05T11:31:35.878000Z\n" +
    //    "d2\tc1\t201.10000000000002\t2021-10-05T11:31:35.878000Z\n" +
    //    "d1\tc1\t101.2\t2021-10-05T12:31:35.878000Z\n" +
    //    "d1\tc2\t102.2\t2021-10-05T12:31:35.878000Z\n" +
    //    "d2\tc1\t201.2\t2021-10-05T12:31:35.878000Z\n" +
    //    "d1\tc1\t101.3\t2021-10-05T13:31:35.878000Z\n" +
    //    "d1\tc2\t102.30000000000001\t2021-10-05T13:31:35.878000Z\n" +
    //    "d2\tc1\t201.3\t2021-10-05T13:31:35.878000Z\n" +
    //    "d1\tc1\t101.4\t2021-10-05T14:31:35.878000Z\n" +
    //    "d1\tc2\t102.4\t2021-10-05T14:31:35.878000Z\n" +
    //    "d2\tc1\t201.4\t2021-10-05T14:31:35.878000Z\n" +
    //    "d1\tc2\t102.5\t2021-10-05T15:31:35.878000Z\n" +
    //    "d2\tc2\t401.1\t2021-10-06T11:31:35.878000Z\n" +
    //    "d2\tc1\t401.20000000000005\t2021-10-06T12:31:35.878000Z\n" +
    //    "d2\tc1\t111.7\t2021-10-06T15:31:35.878000Z\n"
    //  in the assertSql that follows, option #2 has been taken.
    @Test
    public void testSelectExpectedOrder() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table tab(" +
                    "    id symbol index, " +
                    "    name symbol index, " +
                    "    value double, " +
                    "    ts timestamp" +
                    ") timestamp(ts) partition by DAY");
            execute("insert into tab values ('d1', 'c1', 101.1, '2021-10-05T11:31:35.878Z')");
            execute("insert into tab values ('d1', 'c1', 101.2, '2021-10-05T12:31:35.878Z')");
            execute("insert into tab values ('d1', 'c1', 101.3, '2021-10-05T13:31:35.878Z')");
            execute("insert into tab values ('d1', 'c1', 101.4, '2021-10-05T14:31:35.878Z')");
            execute("insert into tab values ('d1', 'c2', 102.1, '2021-10-05T11:31:35.878Z')");
            execute("insert into tab values ('d1', 'c2', 102.2, '2021-10-05T12:31:35.878Z')");
            execute("insert into tab values ('d1', 'c2', 102.3, '2021-10-05T13:31:35.878Z')");
            execute("insert into tab values ('d1', 'c2', 102.4, '2021-10-05T14:31:35.878Z')");
            execute("insert into tab values ('d1', 'c2', 102.5, '2021-10-05T15:31:35.878Z')");
            execute("insert into tab values ('d2', 'c1', 201.1, '2021-10-05T11:31:35.878Z')");
            execute("insert into tab values ('d2', 'c1', 201.2, '2021-10-05T12:31:35.878Z')");
            execute("insert into tab values ('d2', 'c1', 201.3, '2021-10-05T13:31:35.878Z')");
            execute("insert into tab values ('d2', 'c1', 201.4, '2021-10-05T14:31:35.878Z')");
            execute("insert into tab values ('d2', 'c2', 401.1, '2021-10-06T11:31:35.878Z')");
            execute("insert into tab values ('d2', 'c1', 401.2, '2021-10-06T12:31:35.878Z')");
            execute("insert into tab values ('d2', 'c1', 111.7, '2021-10-06T15:31:35.878Z')");
            assertQuery("tab")
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns("""
                            id\tname\tvalue\tts
                            d1\tc1\t101.10000000000001\t2021-10-05T11:31:35.878000Z
                            d1\tc2\t102.10000000000001\t2021-10-05T11:31:35.878000Z
                            d2\tc1\t201.10000000000002\t2021-10-05T11:31:35.878000Z
                            d1\tc1\t101.2\t2021-10-05T12:31:35.878000Z
                            d1\tc2\t102.2\t2021-10-05T12:31:35.878000Z
                            d2\tc1\t201.2\t2021-10-05T12:31:35.878000Z
                            d1\tc1\t101.3\t2021-10-05T13:31:35.878000Z
                            d1\tc2\t102.30000000000001\t2021-10-05T13:31:35.878000Z
                            d2\tc1\t201.3\t2021-10-05T13:31:35.878000Z
                            d1\tc1\t101.4\t2021-10-05T14:31:35.878000Z
                            d1\tc2\t102.4\t2021-10-05T14:31:35.878000Z
                            d2\tc1\t201.4\t2021-10-05T14:31:35.878000Z
                            d1\tc2\t102.5\t2021-10-05T15:31:35.878000Z
                            d2\tc2\t401.1\t2021-10-06T11:31:35.878000Z
                            d2\tc1\t401.20000000000005\t2021-10-06T12:31:35.878000Z
                            d2\tc1\t111.7\t2021-10-06T15:31:35.878000Z
                            """);
        });
    }

    @Test
    public void testSelectFromAliasedTable() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table my_table (sym int, id long)");
            try (RecordCursorFactory factory = select("select sum(a.sym) yo, a.id from my_table a")) {
                Assert.assertNotNull(factory);
            }
        });
    }

    @Test
    public void testSelectUndefinedBindVariable() throws Exception {
        assertMemoryLeak(() -> {
            bindVariableService.clear();
            try (RecordCursorFactory factory = select("select $1+x, $2 from long_sequence(10)")) {
                sink.clear();
                factory.getMetadata().toJson(sink);
                TestUtils.assertEquals("{\"columnCount\":2,\"columns\":[{\"index\":0,\"name\":\"column\",\"type\":\"LONG\"},{\"index\":1,\"name\":\"$2\",\"type\":\"STRING\"}],\"timestampIndex\":-1}", sink);
            }
        });
    }

    @Test
    public void testStrAndNullComparisonInFilter() throws Exception {
        assertQuery("SELECT 1 as res FROM x WHERE x.b > NULL LIMIT 1;")
                .ddl("create table x as " +
                        "(" +
                        "select" +
                        " rnd_double(0)*100 a," +
                        " rnd_symbol(5,4,4,1) b," +
                        " timestamp_sequence(0, 100000000000) k" +
                        " from long_sequence(5)" +
                        ") timestamp(k) partition by DAY")
                .returns("res\n");
    }

    @Test
    public void testStrAndNullComparisonInSelect() throws Exception {
        assertQuery("SELECT x.b > NULL FROM x LIMIT 1;")
                .ddl("create table x as " +
                        "(" +
                        "select" +
                        " rnd_double(0)*100 a," +
                        " rnd_symbol(5,4,4,1) b," +
                        " timestamp_sequence(0, 100000000000) k" +
                        " from long_sequence(5)" +
                        ") timestamp(k) partition by DAY")
                .expectSize()
                .returns("""
                        column
                        false
                        """);
    }

    @Test
    public void testStrComparisonInSelect() throws Exception {
        assertQuery("SELECT a, b, a < b, a > b, a < 'QQ', a >= 'QQ', b < 'QQ', b >= 'QQ' FROM x;")
                .ddl("create table x as " +
                        "(" +
                        "select" +
                        " rnd_str(2,2,5) a," +
                        " rnd_str(2,2,5) b," +
                        " timestamp_sequence(0, 100000000000) k" +
                        " from long_sequence(20)" +
                        ") timestamp(k) partition by DAY")
                .expectSize()
                .returns("""
                        a\tb\tcolumn\tcolumn1\tcolumn2\tcolumn3\tcolumn4\tcolumn5
                        TJ\tCP\tfalse\ttrue\tfalse\ttrue\ttrue\tfalse
                        WH\tRX\tfalse\ttrue\tfalse\ttrue\tfalse\ttrue
                        EH\tRX\ttrue\tfalse\ttrue\tfalse\tfalse\ttrue
                        ZS\tUX\tfalse\ttrue\tfalse\ttrue\tfalse\ttrue
                        BB\tGP\ttrue\tfalse\ttrue\tfalse\ttrue\tfalse
                        WF\tYU\ttrue\tfalse\tfalse\ttrue\tfalse\ttrue
                        EY\tQE\ttrue\tfalse\ttrue\tfalse\ttrue\tfalse
                        BH\tOW\ttrue\tfalse\ttrue\tfalse\ttrue\tfalse
                        PD\tYS\ttrue\tfalse\ttrue\tfalse\tfalse\ttrue
                        EO\tOJ\ttrue\tfalse\ttrue\tfalse\ttrue\tfalse
                        HR\tED\tfalse\ttrue\ttrue\tfalse\ttrue\tfalse
                        QQ\tLO\tfalse\ttrue\tfalse\ttrue\ttrue\tfalse
                        JG\tTJ\ttrue\tfalse\ttrue\tfalse\tfalse\ttrue
                        \t\tfalse\tfalse\tfalse\tfalse\tfalse\tfalse
                        SR\tRF\tfalse\ttrue\tfalse\ttrue\tfalse\ttrue
                        VT\tHG\tfalse\ttrue\tfalse\ttrue\ttrue\tfalse
                        \tZZ\tfalse\tfalse\tfalse\tfalse\tfalse\ttrue
                        DZ\tMY\ttrue\tfalse\ttrue\tfalse\ttrue\tfalse
                        CC\tZO\ttrue\tfalse\ttrue\tfalse\tfalse\ttrue
                        IC\tEK\tfalse\ttrue\ttrue\tfalse\ttrue\tfalse
                        """);
    }

    // https://github.com/questdb/questdb/issues/4981
    @Test
    public void testStringyTypeIntComparison() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t1(c0 INT, c1 SYMBOL, c2 STRING, c3 VARCHAR);");
            execute("INSERT INTO t1(c0) VALUES (1);");

            assertQuery("SELECT t1.c0, t1.c1 FROM t1 WHERE (t1.c1 >= t1.c0);")
                    .noLeakCheck()
                    .returns("c0\tc1\n");
            assertQuery("SELECT t1.c0, t1.c1 FROM t1 WHERE (t1.c2 >= t1.c0);")
                    .noLeakCheck()
                    .returns("c0\tc1\n");
            assertQuery("SELECT t1.c0, t1.c1 FROM t1 WHERE (t1.c3 >= t1.c0);")
                    .noLeakCheck()
                    .returns("c0\tc1\n");
        });
    }

    @Test
    public void testStrippingRowId() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table x (a int)");
            RecordCursorFactory factory = select("select * from '*!*x'");
            Assert.assertNotNull(factory);
            try {
                Assert.assertFalse(factory.recordCursorSupportsRandomAccess());
            } finally {
                Misc.free(factory);
            }
        });
    }

    @Test
    public void testSumDoubleColumn() throws Exception {
        final String expected = "a\tk\n";

        assertQuery("x where 1 = 0")
                .ddl("create table x as " +
                        "(" +
                        "select" +
                        " rnd_double(0)*100 a," +
                        " timestamp_sequence(0, 10000) k" +
                        " from" +
                        " long_sequence(1200000)" +
                        ") timestamp(k) partition by DAY")
                .timestamp("k")
                .expectSize()
                .returns(expected);
    }

    @Test
    public void testSumDoubleColumnPartitionByNone() throws Exception {
        final String expected = "a\tk\n";

        assertQuery("x where 1 = 0")
                .ddl("create table x as " +
                        "(" +
                        "select" +
                        " rnd_double(0)*100 a," +
                        " timestamp_sequence(0, 10000) k" +
                        " from" +
                        " long_sequence(1200000)" +
                        ") timestamp(k)")
                .timestamp("k")
                .expectSize()
                .returns(expected);
    }

    @Test
    public void testSumDoubleColumnWithKahanMethodVectorised1() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table x (ds double)");

            executeInsertStatement(1.0);
            executeInsertStatement(2.0);
        });
    }

    @Test
    public void testSumDoubleColumnWithKahanMethodVectorised2() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table x (ds double)");

            executeInsertStatement(1.0);
            executeInsertStatement(1.0);
            executeInsertStatement(1.0);
            executeInsertStatement(1.0);
            executeInsertStatement(1.0);
            executeInsertStatement(1.0);
            executeInsertStatement(1.0);
            executeInsertStatement(1.0);
            executeInsertStatement(0.0);
            executeInsertStatement(0.0);
        });
    }

    @Test
    public void testSumDoubleColumnWithKahanMethodVectorised3() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table x (ds double)");

            executeInsertStatement(1.0);
            executeInsertStatement(1.0);
            executeInsertStatement(1.0);
            executeInsertStatement(1.0);
            executeInsertStatement(1.0);
            executeInsertStatement(1.0);
            executeInsertStatement(1.0);
            executeInsertStatement(1.0);

            executeInsertStatement(1.0);
            executeInsertStatement(1.0);
            executeInsertStatement(1.0);
            executeInsertStatement(1.0);
            executeInsertStatement(0.0);
        });
    }

    @Test
    public void testSumDoubleColumnWithnulls() throws Exception {
        final String expected = "a\tk\n";

        assertQuery("x where 1 = 0")
                .ddl("create table x as " +
                        "(" +
                        "select" +
                        " rnd_double(2)*100 a," +
                        " timestamp_sequence(0, 10000) k" +
                        " from" +
                        " long_sequence(1200000)" +
                        ") timestamp(k) partition by DAY")
                .timestamp("k")
                .expectSize()
                .returns(expected);
    }

    @Test
    public void testSymbolStrB() throws Exception {
        assertQuery("select cast(a as string) a from x order by 1 desc")
                .ddl("create table x as (select rnd_symbol('A','B','C') a, timestamp_sequence(0, 10000) k from long_sequence(5)) timestamp(k)")
                .expectSize()
                .returns("a\nC\nC\nB\nA\nA\n");
    }

    @Test
    public void testTableReaderRemainsUsableAfterClosingAllButNLatestOpenPartitions() throws Exception {
        node1.setProperty(PropertyKey.CAIRO_INACTIVE_READER_MAX_OPEN_PARTITIONS, 2);

        assertMemoryLeak(() -> {
            execute("create table x as (" +
                    "select" +
                    " rnd_symbol('foo','bar') s," +
                    " timestamp_sequence(0, 10000000000) ts" +
                    " from long_sequence(50)" +
                    ") timestamp(ts) partition by DAY");

            // we need have more partitions than maxOpenPartitions for this test
            String expected = """
                    count_distinct
                    6
                    """;
            assertQuery("select count_distinct(timestamp_floor('d', ts)) from x")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns(expected);
            assertQuery("select count(distinct timestamp_floor('d', ts)) from x")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns(expected);

            for (int i = 0; i < 10; i++) {
                assertQuery("select ts, s, count() from x sample by 1d align to first observation")
                        .noLeakCheck()
                        .timestamp("ts")
                        .noRandomAccess()
                        .returns("""
                                ts\ts\tcount
                                1970-01-01T00:00:00.000000Z\tfoo\t4
                                1970-01-01T00:00:00.000000Z\tbar\t5
                                1970-01-02T00:00:00.000000Z\tfoo\t6
                                1970-01-02T00:00:00.000000Z\tbar\t3
                                1970-01-03T00:00:00.000000Z\tbar\t5
                                1970-01-03T00:00:00.000000Z\tfoo\t3
                                1970-01-04T00:00:00.000000Z\tfoo\t5
                                1970-01-04T00:00:00.000000Z\tbar\t4
                                1970-01-05T00:00:00.000000Z\tbar\t5
                                1970-01-05T00:00:00.000000Z\tfoo\t4
                                1970-01-06T00:00:00.000000Z\tbar\t3
                                1970-01-06T00:00:00.000000Z\tfoo\t3
                                """);
                // verify that the reader doesn't keep all partitions open once it's returned back to the pool
                try (TableReader reader = engine.getReader("x")) {
                    Assert.assertEquals(6, reader.getPartitionCount());
                    Assert.assertEquals(configuration.getInactiveReaderMaxOpenPartitions(), reader.getOpenPartitionCount());
                    Assert.assertEquals(2, configuration.getInactiveReaderMaxOpenPartitions());
                }
            }
        });
    }

    @Test
    public void testTimestampCrossReference() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table x (val double, t timestamp)");
            execute("create table y (timestamp timestamp, d double)");
            execute("insert into y select timestamp_sequence(cast('2018-01-31T23:00:00.000000Z' as timestamp), 100), rnd_double() from long_sequence(1000)");

            // to shut up memory leak check
            engine.clear();
            assertQuery("""
                    SELECT
                        t as "time",
                        avg(d) as visMiles
                    FROM ((x timestamp(t)) WHERE t BETWEEN '2018-01-31T23:00:00Z' AND '2018-02-28T22:59:59Z')
                    ASOF JOIN (y timestamp(timestamp))
                    SAMPLE BY 20s""")
                    .ddl("insert into x select rnd_double(), timestamp_sequence(cast('2018-01-31T23:00:00.000000Z' as timestamp), 10000) from long_sequence(100000)")
                    .timestamp("time")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            time\tvisMiles
                            2018-01-31T23:00:00.000000Z\t0.26625499503275796
                            2018-01-31T23:00:20.000000Z\t0.2647050470565634
                            2018-01-31T23:00:40.000000Z\t0.2647050470565634
                            2018-01-31T23:01:00.000000Z\t0.2647050470565634
                            2018-01-31T23:01:20.000000Z\t0.2647050470565634
                            2018-01-31T23:01:40.000000Z\t0.2647050470565634
                            2018-01-31T23:02:00.000000Z\t0.2647050470565634
                            2018-01-31T23:02:20.000000Z\t0.2647050470565634
                            2018-01-31T23:02:40.000000Z\t0.2647050470565634
                            2018-01-31T23:03:00.000000Z\t0.2647050470565634
                            2018-01-31T23:03:20.000000Z\t0.2647050470565634
                            2018-01-31T23:03:40.000000Z\t0.2647050470565634
                            2018-01-31T23:04:00.000000Z\t0.2647050470565634
                            2018-01-31T23:04:20.000000Z\t0.2647050470565634
                            2018-01-31T23:04:40.000000Z\t0.2647050470565634
                            2018-01-31T23:05:00.000000Z\t0.2647050470565634
                            2018-01-31T23:05:20.000000Z\t0.2647050470565634
                            2018-01-31T23:05:40.000000Z\t0.2647050470565634
                            2018-01-31T23:06:00.000000Z\t0.2647050470565634
                            2018-01-31T23:06:20.000000Z\t0.2647050470565634
                            2018-01-31T23:06:40.000000Z\t0.2647050470565634
                            2018-01-31T23:07:00.000000Z\t0.2647050470565634
                            2018-01-31T23:07:20.000000Z\t0.2647050470565634
                            2018-01-31T23:07:40.000000Z\t0.2647050470565634
                            2018-01-31T23:08:00.000000Z\t0.2647050470565634
                            2018-01-31T23:08:20.000000Z\t0.2647050470565634
                            2018-01-31T23:08:40.000000Z\t0.2647050470565634
                            2018-01-31T23:09:00.000000Z\t0.2647050470565634
                            2018-01-31T23:09:20.000000Z\t0.2647050470565634
                            2018-01-31T23:09:40.000000Z\t0.2647050470565634
                            2018-01-31T23:10:00.000000Z\t0.2647050470565634
                            2018-01-31T23:10:20.000000Z\t0.2647050470565634
                            2018-01-31T23:10:40.000000Z\t0.2647050470565634
                            2018-01-31T23:11:00.000000Z\t0.2647050470565634
                            2018-01-31T23:11:20.000000Z\t0.2647050470565634
                            2018-01-31T23:11:40.000000Z\t0.2647050470565634
                            2018-01-31T23:12:00.000000Z\t0.2647050470565634
                            2018-01-31T23:12:20.000000Z\t0.2647050470565634
                            2018-01-31T23:12:40.000000Z\t0.2647050470565634
                            2018-01-31T23:13:00.000000Z\t0.2647050470565634
                            2018-01-31T23:13:20.000000Z\t0.2647050470565634
                            2018-01-31T23:13:40.000000Z\t0.2647050470565634
                            2018-01-31T23:14:00.000000Z\t0.2647050470565634
                            2018-01-31T23:14:20.000000Z\t0.2647050470565634
                            2018-01-31T23:14:40.000000Z\t0.2647050470565634
                            2018-01-31T23:15:00.000000Z\t0.2647050470565634
                            2018-01-31T23:15:20.000000Z\t0.2647050470565634
                            2018-01-31T23:15:40.000000Z\t0.2647050470565634
                            2018-01-31T23:16:00.000000Z\t0.2647050470565634
                            2018-01-31T23:16:20.000000Z\t0.2647050470565634
                            """);
        });
    }

    @Test
    public void testTimestampPropagation() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table readings (sensorId int)");
            execute("create table sensors (ID int, make symbol, city symbol)");
            assertQuery("SELECT * FROM readings JOIN(SELECT ID sensId, make, city FROM sensors) ON readings.sensorId = sensId")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("sensorId\tsensId\tmake\tcity\n");
        });
    }

    @Test
    public void testUnionAllSampleBy() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE trades (price DOUBLE, timestamp TIMESTAMP) TIMESTAMP(timestamp) PARTITION BY DAY");
            execute("CREATE TABLE trades_agg (high DOUBLE, timestamp TIMESTAMP)");
            execute("""
                    INSERT INTO trades VALUES
                     (10.0, '2024-01-01T00:00:10Z'),
                     (20.0, '2024-01-01T00:00:40Z'),
                     (15.0, '2024-01-01T00:01:20Z')""");
            execute("""
                    INSERT INTO trades_agg VALUES
                     (50.0, '2024-01-01T00:02:00Z'),
                     (60.0, '2024-01-01T00:03:00Z')""");
            assertQuery("""
                    SELECT high FROM (
                        SELECT timestamp, max(price) AS high FROM trades SAMPLE BY 1m
                        UNION ALL
                        SELECT timestamp, high FROM trades_agg
                    )""")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            high
                            20.0
                            15.0
                            50.0
                            60.0
                            """);
        });
    }

    @Test
    public void testUnionAllSampleBy2() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE trades (price DOUBLE, timestamp TIMESTAMP) TIMESTAMP(timestamp) PARTITION BY DAY");
            execute("CREATE TABLE trades_agg (high DOUBLE, timestamp TIMESTAMP)");
            execute("""
                    INSERT INTO trades VALUES
                     (10.0, '2024-01-01T00:00:10Z'),
                     (20.0, '2024-01-01T00:00:40Z'),
                     (15.0, '2024-01-01T00:01:20Z')""");
            execute("""
                    INSERT INTO trades_agg VALUES
                     (50.0, '2024-01-01T00:02:00Z'),
                     (60.0, '2024-01-01T00:03:00Z')""");
            assertQuery("""
                    SELECT high FROM (
                        SELECT timestamp, high FROM trades_agg
                        UNION ALL
                        SELECT timestamp, max(price) AS high FROM trades SAMPLE BY 1m
                    )""")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            high
                            50.0
                            60.0
                            20.0
                            15.0
                            """);
        });
    }

    @Test
    public void testUnionAllWithFilterUsesAliasFromFirstBranch() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t1 (name1 VARCHAR, ts1 TIMESTAMP, sym1 SYMBOL) TIMESTAMP(ts1)");
            execute("CREATE TABLE t2 (name2 VARCHAR, ts2 TIMESTAMP, sym2 SYMBOL) TIMESTAMP(ts2)");
            execute("""
                    INSERT INTO t1 VALUES
                     ('alice', '2025-12-01T01:30:00Z', 'X'),
                     ('bob', '2025-12-01T05:00:00Z', 'Y')""");
            execute("""
                    INSERT INTO t2 VALUES
                     ('carol', '2025-12-01T02:00:00Z', 'A'),
                     ('dave', '2025-12-01T05:00:00Z', 'B')""");
            // Query assigns the "ts" alias to the TIMESTAMP column in the first branch,
            // but to the SYMBOL column in the second branch.
            // WHERE honors the alias assignment in the first branch.
            assertQuery("""
                    SELECT ts FROM (
                        SELECT name1, ts1 ts, sym1 FROM t1
                        UNION ALL
                        SELECT name2, ts2, sym2 ts FROM t2
                    ) WHERE ts IN '2025-12-01T01;2h'
                    """)
                    .timestamp("")
                    .noRandomAccess()
                    .noLeakCheck()
                    .returns("""
                            ts
                            2025-12-01T01:30:00.000000Z
                            2025-12-01T02:00:00.000000Z
                            """);
        });
    }

    @Test
    public void testUnionCastMatrix() throws Exception {
        final int[][] expected = new int[ColumnType.NULL + 1][ColumnType.NULL + 1];
        for (int typeA = 0; typeA <= ColumnType.NULL; typeA++) {
            for (int typeB = 0; typeB <= ColumnType.NULL; typeB++) {
                final boolean skip = ColumnType.isGeoType(typeA) || ColumnType.isGeoType(typeB)
                        || ColumnType.isDecimalType(typeA) || ColumnType.isDecimalType(typeB);
                expected[typeA][typeB] = skip ? -1 : ColumnType.commonWideningType(typeA, typeB);
                if (!skip && typeA != ColumnType.ARRAY && typeB != ColumnType.ARRAY
                        && typeA != ColumnType.INTERVAL && typeB != ColumnType.INTERVAL) {
                    Assert.assertEquals(
                            ColumnType.nameOf(typeA) + " vs " + ColumnType.nameOf(typeB),
                            expected[typeA][typeB],
                            SetOperationCasts.getUnionCastType(typeA, typeB)
                    );
                }
            }
        }
        Assert.assertTrue(expectedUnionCastMatrixIsSymmetrical(expected));
    }

    @Test
    public void testUnionCastTypeSymmetry() throws Exception {
        for (int typeA = 0; typeA <= ColumnType.INTERVAL; typeA++) {
            for (int typeB = 0; typeB <= typeA; typeB++) {
                if (ColumnType.isGenericType(typeA) || ColumnType.isGenericType(typeB)) {
                    continue;
                }
                Assert.assertEquals(
                        "typeA: " + typeA + ", typeB: " + typeB,
                        SetOperationCasts.getUnionCastType(typeA, typeB),
                        SetOperationCasts.getUnionCastType(typeB, typeA)
                );
            }
        }
    }

    @Test
    public void testUnionOfSymbolAndStringStaysString() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE ta (s SYMBOL)");
            execute("CREATE TABLE ts (s STRING)");
            execute("INSERT INTO ta VALUES ('a'), ('b')");
            execute("INSERT INTO ts VALUES ('c')");

            // A branch that is not SYMBOL keeps the union result STRING: re-symbolisation only
            // kicks in when every contributing branch is SYMBOL.
            assertQuery("SELECT s FROM ta UNION ALL SELECT s FROM ts")
                    .noLeakCheck().columnType(0, ColumnType.STRING).noRandomAccess().expectSize()
                    .returns("s\na\nb\nc\n");
            assertQuery("SELECT s FROM ts UNION ALL SELECT s FROM ta")
                    .noLeakCheck().columnType(0, ColumnType.STRING).noRandomAccess().expectSize()
                    .returns("s\nc\na\nb\n");
        });
    }

    @Test
    public void testUnionOfSymbolColumnsAggregateFunctions() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE ta (s SYMBOL)");
            execute("CREATE TABLE tb (s SYMBOL)");
            execute("INSERT INTO ta VALUES ('a'), ('a')");
            execute("INSERT INTO tb VALUES ('b'), (NULL)");

            // mode/first/last over a union symbol resolve it through getInt (the merged dictionary
            // key) and valueOf, not a static table. UNION ALL preserves branch order (ta rows then
            // tb rows), so first is 'a' and last is the trailing NULL; mode is 'a' (seen twice) and
            // count(s) skips the NULL.
            assertQuery("SELECT first(s) f, last(s) l, mode(s) m, count(s) c FROM (ta UNION ALL tb)")
                    .noLeakCheck().noRandomAccess().expectSize()
                    .returns("f\tl\tm\tc\na\t\ta\t3\n");
        });
    }

    @Test
    public void testUnionOfSymbolColumnsCastsBackToSymbol() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE ta (s SYMBOL, v LONG)");
            execute("CREATE TABLE tb (s SYMBOL, v LONG)");
            execute("CREATE TABLE tc (s SYMBOL, v LONG)");
            execute("INSERT INTO ta VALUES ('a', 1), ('b', 2)");
            execute("INSERT INTO tb VALUES ('c', 3), ('a', 4)");
            execute("INSERT INTO tc VALUES ('d', 5)");

            // UNION ALL of two SYMBOL columns comes back as SYMBOL, re-symbolised once at the end
            // of the chain, rather than left as the STRING the union produces internally. Each
            // assertion drives a full cursor pass, so the re-symbolised values are checked too.
            assertQuery("SELECT s FROM ta UNION ALL SELECT s FROM tb")
                    .noLeakCheck().columnType(0, ColumnType.SYMBOL).noRandomAccess().expectSize()
                    .returns("s\na\nb\nc\na\n");
            // UNION (distinct) too.
            assertQuery("SELECT s FROM ta UNION SELECT s FROM tb")
                    .noLeakCheck().columnType(0, ColumnType.SYMBOL).noRandomAccess()
                    .returns("s\na\nb\nc\n");
            // N-way chain: still SYMBOL, wrapped only once at the outermost level.
            assertQuery("SELECT s FROM ta UNION ALL SELECT s FROM tb UNION ALL SELECT s FROM tc")
                    .noLeakCheck().columnType(0, ColumnType.SYMBOL).noRandomAccess().expectSize()
                    .returns("s\na\nb\nc\na\nd\n");
            // Constant symbols have no backing table dictionary yet still round-trip.
            assertQuery("SELECT cast('x' AS SYMBOL) s FROM long_sequence(1) UNION ALL SELECT cast('y' AS SYMBOL) s FROM long_sequence(1)")
                    .noLeakCheck().columnType(0, ColumnType.SYMBOL).noRandomAccess().expectSize()
                    .returns("s\nx\ny\n");
            // EXCEPT keeps side-A symbols natively (unaffected by re-symbolisation). Its cursor
            // materialises the result, so it supports random access.
            assertQuery("SELECT s FROM ta EXCEPT SELECT s FROM tb")
                    .noLeakCheck().columnType(0, ColumnType.SYMBOL)
                    .returns("s\nb\n");
        });
    }

    @Test
    public void testUnionOfSymbolColumnsClearsMaskForEarlyStringLeg() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE ta (s1 SYMBOL, s2 SYMBOL)");
            execute("CREATE TABLE tb (s1 SYMBOL, s2 SYMBOL)");
            execute("CREATE TABLE tc (s1 STRING, s2 SYMBOL)");
            execute("INSERT INTO ta VALUES ('a', 'p')");
            execute("INSERT INTO tb VALUES ('b', 'q')");
            execute("INSERT INTO tc VALUES ('c', 'r')");

            // s1 (the earlier candidate) stops qualifying at the third leg while s2 (the later one)
            // survives. The in-place mask compaction must drop candidate slot 0 and shift the retained
            // s2 down into it, so the write index trails the read index - the arrangement
            // testUnionOfSymbolColumnsClearsMaskForLateStringLeg (a trailing-column drop, write and
            // read indices stay aligned) never reaches.
            assertQuery("SELECT s1, s2 FROM ta UNION ALL SELECT s1, s2 FROM tb UNION ALL SELECT s1, s2 FROM tc")
                    .noLeakCheck().columnType(0, ColumnType.STRING).columnType(1, ColumnType.SYMBOL)
                    .noRandomAccess().expectSize()
                    .returns("s1\ts2\na\tp\nb\tq\nc\tr\n");
            assertQuery("SELECT s1, s2 FROM ta UNION SELECT s1, s2 FROM tb UNION SELECT s1, s2 FROM tc")
                    .noLeakCheck().columnType(0, ColumnType.STRING).columnType(1, ColumnType.SYMBOL)
                    .noRandomAccess()
                    .returns("s1\ts2\na\tp\nb\tq\nc\tr\n");
        });
    }

    @Test
    public void testUnionOfSymbolColumnsClearsMaskForLateStringLeg() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE ta (s1 SYMBOL, s2 SYMBOL)");
            execute("CREATE TABLE tb (s1 SYMBOL, s2 SYMBOL)");
            execute("CREATE TABLE tc (s1 SYMBOL, s2 STRING)");
            execute("INSERT INTO ta VALUES ('a', 'p')");
            execute("INSERT INTO tb VALUES ('b', 'q')");
            execute("INSERT INTO tc VALUES ('c', 'r')");

            // s2 stops qualifying for re-symbolisation only at the third leg. This pins
            // recursive mask clearing for both UNION implementations.
            assertQuery("SELECT s1, s2 FROM ta UNION ALL SELECT s1, s2 FROM tb UNION ALL SELECT s1, s2 FROM tc")
                    .noLeakCheck().columnType(0, ColumnType.SYMBOL).columnType(1, ColumnType.STRING)
                    .noRandomAccess().expectSize()
                    .returns("s1\ts2\na\tp\nb\tq\nc\tr\n");
            assertQuery("SELECT s1, s2 FROM ta UNION SELECT s1, s2 FROM tb UNION SELECT s1, s2 FROM tc")
                    .noLeakCheck().columnType(0, ColumnType.SYMBOL).columnType(1, ColumnType.STRING)
                    .noRandomAccess()
                    .returns("s1\ts2\na\tp\nb\tq\nc\tr\n");
        });
    }

    @Test
    public void testUnionOfSymbolColumnsCountDistinct() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE ta (s SYMBOL)");
            execute("CREATE TABLE tb (s SYMBOL)");
            execute("INSERT INTO ta VALUES ('a'), ('b'), ('a')");
            execute("INSERT INTO tb VALUES ('b'), ('c')");

            // DISTINCT over a symbol union keeps the SYMBOL type and collapses duplicates
            // across both branches.
            assertQuery("SELECT DISTINCT s FROM (ta UNION ALL tb) ORDER BY s")
                    .noLeakCheck().columnType(0, ColumnType.SYMBOL).expectSize().returns("s\na\nb\nc\n");
            // count_distinct / count(DISTINCT) drive the symbol through getInt, whose lazy
            // dictionary assigns one key per distinct value, so the count is the distinct
            // string count across both branches.
            assertQuery("SELECT count_distinct(s) c FROM (ta UNION ALL tb)")
                    .noLeakCheck().noRandomAccess().expectSize().returns("c\n3\n");
            assertQuery("SELECT count(DISTINCT s) c FROM (ta UNION ALL tb)")
                    .noLeakCheck().noRandomAccess().expectSize().returns("c\n3\n");
        });
    }

    @Test
    public void testUnionOfSymbolColumnsCountDoesNotMaterializeKeys() throws Exception {
        assertMemoryLeak(() -> {
            // Keep the input cardinality high enough to exercise dictionary growth without
            // making the regression depend on the test JVM's heap size.
            execute("CREATE TABLE ta AS (SELECT x::SYMBOL s FROM long_sequence(50_000))");
            execute("CREATE TABLE tb AS (SELECT (x + 50_000)::SYMBOL s FROM long_sequence(50_000))");

            try (RecordCursorFactory factory = select("SELECT count(s) FROM (ta UNION ALL tb)")) {
                // UnionSymbolCastRecordCursorFactory is LEGACY's union projection; BATCH handles union symbol dictionaries natively.
                final ObjList<CastStrToSymbolFunctionFactory.Func> symbolCasts =
                        sqlExecutionContext.getQueryEngine() == QueryEngine.BATCH ? null : findUnionSymbolCasts(factory);
                if (symbolCasts != null) {
                    Assert.assertEquals(1, symbolCasts.size());
                }
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    Assert.assertTrue(cursor.hasNext());
                    Assert.assertEquals(100_000, cursor.getRecord().getLong(0));
                    Assert.assertFalse(cursor.hasNext());

                    // count(K) only needs nullness. In particular, consuming all 100k distinct
                    // values must not populate the union's lazy symbol dictionary.
                    if (symbolCasts != null) {
                        Assert.assertNull(symbolCasts.getQuick(0).valueOf(0));
                    }
                }
            }
        });
    }

    @Test
    public void testUnionOfSymbolColumnsCountHandlesNullWithoutMaterializingKeys() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE ta (s SYMBOL, g INT)");
            execute("CREATE TABLE tb (s SYMBOL, g INT)");
            execute("INSERT INTO ta VALUES ('a', 1), (NULL, 1), (NULL, 2)");
            execute("INSERT INTO tb VALUES ('b', 1), ('c', 2), (NULL, 2)");

            try (RecordCursorFactory factory = select("SELECT count(s) FROM (ta UNION ALL tb)")) {
                // UnionSymbolCastRecordCursorFactory is LEGACY's union projection; BATCH handles union symbol dictionaries natively.
                final ObjList<CastStrToSymbolFunctionFactory.Func> symbolCasts =
                        sqlExecutionContext.getQueryEngine() == QueryEngine.BATCH ? null : findUnionSymbolCasts(factory);
                if (symbolCasts != null) {
                    Assert.assertEquals(1, symbolCasts.size());
                }
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    final Record record = cursor.getRecord();
                    Assert.assertTrue(cursor.hasNext());
                    Assert.assertEquals(3, record.getLong(0));
                    Assert.assertFalse(cursor.hasNext());
                    if (symbolCasts != null) {
                        Assert.assertNull(symbolCasts.getQuick(0).valueOf(0));
                    }
                }
            }

            try (RecordCursorFactory factory = select("""
                    SELECT g, count(s) c
                    FROM (
                        SELECT s, g FROM ta
                        UNION ALL
                        SELECT s, g FROM tb
                    )
                    GROUP BY g
                    ORDER BY g
                    """)) {
                // UnionSymbolCastRecordCursorFactory is LEGACY's union projection; BATCH handles union symbol dictionaries natively.
                final ObjList<CastStrToSymbolFunctionFactory.Func> symbolCasts =
                        sqlExecutionContext.getQueryEngine() == QueryEngine.BATCH ? null : findUnionSymbolCasts(factory);
                if (symbolCasts != null) {
                    Assert.assertEquals(1, symbolCasts.size());
                }
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    final Record record = cursor.getRecord();
                    Assert.assertTrue(cursor.hasNext());
                    Assert.assertEquals(1, record.getInt(0));
                    Assert.assertEquals(2, record.getLong(1));
                    Assert.assertTrue(cursor.hasNext());
                    Assert.assertEquals(2, record.getInt(0));
                    Assert.assertEquals(1, record.getLong(1));
                    Assert.assertFalse(cursor.hasNext());
                    if (symbolCasts != null) {
                        Assert.assertNull(symbolCasts.getQuick(0).valueOf(0));
                    }
                }
            }
        });
    }

    @Test
    public void testUnionOfSymbolColumnsCreateIndexedTableAsSelect() throws Exception {
        assertMemoryLeak(() -> {
            // The reproduction from #6203. CREATE TABLE ... INDEX(f) validates the
            // declaration against the SELECT's result type, so while a symbol-only union widened
            // to STRING the clause failed with "indexes are supported only for SYMBOL columns: f"
            // and the reporter had to re-cast the column back through a subquery.
            execute("""
                    CREATE TABLE tab AS (
                        SELECT 'IDX_SYMBOL'::SYMBOL AS f FROM long_sequence(3)
                        UNION ALL
                        SELECT 'OTHER_SYMBOL'::SYMBOL AS f FROM long_sequence(2)
                    ), INDEX(f)""");

            // Assert the index really exists rather than that the DDL merely parsed: the column
            // has to be SYMBOL and carry a BITMAP index with a real block capacity. Note
            // symbolCached is false here where testUnionOfSymbolColumnsCreateTableAsSelect sees
            // true. SqlParser.parseCreateTableIndexDef mints a column model for the indexed name
            // and never calls setSymbolCacheFlag, so the model keeps the false that clear() left,
            // while the inferred path hardcodes true. Any CTAS with a bare INDEX(...) loses symbol
            // caching that way, union or not, and it predates this change - so this row records
            // today's behaviour rather than endorsing it.
            assertQuery("SHOW COLUMNS FROM tab")
                    .noLeakCheck().noRandomAccess()
                    .returns("column\ttype\tindexed\tindexBlockCapacity\tsymbolCached\tsymbolCapacity\tsymbolTableSize\tdesignated\tupsertKey\tindexType\tindexInclude\n" +
                            "f\tSYMBOL\ttrue\t256\tfalse\t128\t2\tfalse\tfalse\tBITMAP\t\n");

            // And that the indexed column reads back, including through a lookup the index
            // actually serves - which is the point of the issue, so pin the scan too.
            assertQuery("SELECT f, count() c FROM tab ORDER BY f")
                    .noLeakCheck().columnType(0, ColumnType.SYMBOL).expectSize()
                    .returns("f\tc\nIDX_SYMBOL\t3\nOTHER_SYMBOL\t2\n");
            assertQuery("SELECT count() c FROM tab WHERE f = 'IDX_SYMBOL'")
                    .noLeakCheck().noRandomAccess().expectSize()
                    .withPlanContaining("Index forward scan on: f")
                    .withBatchPlan("""
                            ---------------------------------------
                            | Id | Operation    | Table | Workers |
                            ---------------------------------------
                            |  0 | Group By     |       |       1 |
                            |* 1 | └─Frame Scan | tab   |       1 |
                            ---------------------------------------
                            
                              0 - values: [count() AS c]
                              1 - filter: f = 'IDX_SYMBOL'
                                  selectivity: at least 3 of 5 sampled rows, threshold 1/4
                            """)
                    .returns("c\n3\n");
        });
    }

    @Test
    public void testUnionOfSymbolColumnsCreateTableAsSelect() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE ta (s SYMBOL, v LONG)");
            execute("CREATE TABLE tb (s SYMBOL, v LONG)");
            execute("INSERT INTO ta VALUES ('a', 1), ('b', 2)");
            execute("INSERT INTO tb VALUES ('c', 3), ('a', 4)");

            // CTAS derives the new table's schema from the union's result type, so a symbol-only
            // union now materialises a SYMBOL column where it previously widened it to STRING.
            execute("CREATE TABLE tu AS (SELECT s FROM ta UNION ALL SELECT s FROM tb)");

            assertQuery("SELECT s FROM tu")
                    .noLeakCheck().columnType(0, ColumnType.SYMBOL).expectSize()
                    .returns("s\na\nb\nc\na\n");

            // Pin the created column's storage parameters, not just its type. A union carries no
            // source symbol metadata to inherit - the set operation widens SYMBOL to STRING
            // internally and the projection re-declares the column - so capacity, cache flag and
            // index all come from defaults. Those choose the on-disk layout and the write cost,
            // and they surface again through SHOW CREATE TABLE, materialized-view definitions and
            // replicated schemas, so a silent change here is user-visible well beyond this query.
            // A union over high-cardinality symbols therefore lands on the default 128 capacity.
            assertQuery("SHOW COLUMNS FROM tu")
                    .noLeakCheck().noRandomAccess()
                    .returns("column\ttype\tindexed\tindexBlockCapacity\tsymbolCached\tsymbolCapacity\tsymbolTableSize\tdesignated\tupsertKey\tindexType\tindexInclude\n" +
                            "s\tSYMBOL\tfalse\t0\ttrue\t128\t3\tfalse\tfalse\t\t\n");
        });
    }

    @Test
    public void testUnionOfSymbolColumnsCreateWalTableAsSelect() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE ta (s SYMBOL, ts TIMESTAMP)");
            execute("CREATE TABLE tb (s SYMBOL, ts TIMESTAMP)");
            execute("INSERT INTO ta VALUES ('a', 1::TIMESTAMP), (NULL, 2::TIMESTAMP)");
            execute("INSERT INTO tb VALUES ('b', 3::TIMESTAMP), ('a', 4::TIMESTAMP)");

            // WAL CTAS takes its column type from the union and writes through the WAL
            // path. Applying the WAL must retain both SYMBOL metadata and the NULL key.
            execute("CREATE TABLE tu AS (SELECT s, ts FROM ta UNION ALL SELECT s, ts FROM tb) "
                    + "TIMESTAMP(ts) PARTITION BY DAY WAL");
            drainWalQueue();

            assertQuery("SELECT s FROM tu ORDER BY ts")
                    .noLeakCheck().columnType(0, ColumnType.SYMBOL).expectSize()
                    .returns("s\na\n\nb\na\n");
            assertQuery("SELECT count(*) c FROM tu WHERE s IS NULL")
                    .noLeakCheck().noRandomAccess().expectSize().returns("c\n1\n");
        });
    }

    @Test
    public void testUnionOfSymbolColumnsDistinctTranslatesNativeKeysPerSource() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE ta (s SYMBOL)");
            execute("CREATE TABLE tb (s SYMBOL)");
            // Both source dictionaries assign native key 0, but to different text. A distinct
            // UNION switches to B through UnionRecordCursor.switchToCursorB(), not the UNION ALL
            // transition covered elsewhere, so the projection must refresh its source tracker.
            execute("INSERT INTO ta VALUES ('a')");
            execute("INSERT INTO tb VALUES ('b')");

            try (RecordCursorFactory factory = select("SELECT s FROM ta UNION SELECT s FROM tb")) {
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    final SymbolTable resultTable = cursor.getSymbolTable(0);
                    final Record record = cursor.getRecord();

                    Assert.assertTrue(cursor.hasNext());
                    final int aKey = record.getInt(0);
                    TestUtils.assertEquals("a", resultTable.valueOf(aKey));

                    Assert.assertTrue(cursor.hasNext());
                    final int bKey = record.getInt(0);
                    Assert.assertNotEquals(aKey, bKey);
                    TestUtils.assertEquals("b", resultTable.valueOf(bKey));
                    Assert.assertFalse(cursor.hasNext());
                }
            }
        });
    }

    @Test
    public void testUnionOfSymbolColumnsDynamicEqualityDoesNotMaterializeKeys() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE ta AS (SELECT x::SYMBOL s, x::SYMBOL expected FROM long_sequence(1000))");
            execute("CREATE TABLE tb AS (SELECT (x + 1000)::SYMBOL s, (x + 1001)::SYMBOL expected FROM long_sequence(1000))");

            try (RecordCursorFactory factory = select("SELECT s FROM (ta UNION ALL tb) WHERE s = expected")) {
                // UnionSymbolCastRecordCursorFactory is LEGACY's union projection; BATCH handles union symbol dictionaries natively.
                final ObjList<CastStrToSymbolFunctionFactory.Func> symbolCasts =
                        sqlExecutionContext.getQueryEngine() == QueryEngine.BATCH ? null : findUnionSymbolCasts(factory);
                if (symbolCasts != null) {
                    Assert.assertEquals(2, symbolCasts.size());
                }
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    int rowCount = 0;
                    while (cursor.hasNext()) {
                        rowCount++;
                    }
                    Assert.assertEquals(1000, rowCount);

                    // Both sides are non-static SYMBOL columns, so equality compares their
                    // string values and leaves both lazy dictionaries untouched.
                    if (symbolCasts != null) {
                        Assert.assertNull(symbolCasts.getQuick(0).valueOf(0));
                        Assert.assertNull(symbolCasts.getQuick(1).valueOf(0));
                    }
                }
            }
        });
    }

    @Test
    public void testUnionOfSymbolColumnsDynamicSourcesPreferTextAccess() throws Exception {
        assertMemoryLeak(() -> {
            try (RecordCursorFactory factory = select("""
                    SELECT x::STRING::SYMBOL s FROM long_sequence(3)
                    UNION ALL
                    SELECT (x + 3)::STRING::SYMBOL s FROM long_sequence(3)
                    """)) {
                // UnionSymbolCastRecordCursorFactory is LEGACY's union projection; BATCH handles union symbol dictionaries natively.
                final ObjList<CastStrToSymbolFunctionFactory.Func> symbolCasts =
                        sqlExecutionContext.getQueryEngine() == QueryEngine.BATCH ? null : findUnionSymbolCasts(factory);
                if (symbolCasts != null) {
                    Assert.assertEquals(1, symbolCasts.size());
                }
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    final SymbolTable symbolTable = cursor.getSymbolTable(0);
                    if (symbolCasts != null) {
                        Assert.assertFalse(symbolTable.supportsKeyValueAccess());
                        Assert.assertFalse(cursor.newSymbolTable(0).supportsKeyValueAccess());
                    }

                    final Record record = cursor.getRecord();
                    final String[] expected = {"1", "2", "3", "4", "5", "6"};
                    for (String value : expected) {
                        Assert.assertTrue(cursor.hasNext());
                        TestUtils.assertEquals(value, record.getSymA(0));
                    }
                    Assert.assertFalse(cursor.hasNext());

                    // QWP follows supportsKeyValueAccess(). Keeping it on the text path for an
                    // all-dynamic union must leave the query-scoped merged dictionary untouched.
                    if (symbolCasts != null) {
                        Assert.assertNull(symbolCasts.getQuick(0).valueOf(0));
                    }
                }
            }
        });
    }

    @Test
    public void testUnionOfSymbolColumnsFollowedByNonUnionSetOperation() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE ta (s SYMBOL)");
            execute("CREATE TABLE tb (s SYMBOL)");
            execute("CREATE TABLE tc (s SYMBOL)");
            execute("INSERT INTO ta VALUES ('a')");
            execute("INSERT INTO tb VALUES ('b')");
            execute("INSERT INTO tc VALUES ('b')");

            final String[] unionOperations = {"UNION", "UNION ALL"};
            final String[] followingOperations = {"EXCEPT", "EXCEPT ALL", "INTERSECT", "INTERSECT ALL"};
            for (String unionOperation : unionOperations) {
                for (String followingOperation : followingOperations) {
                    final String expected = followingOperation.startsWith("EXCEPT") ? "s\na\n" : "s\nb\n";
                    final String flatQuery = "SELECT s FROM ta " + unionOperation
                            + " SELECT s FROM tb " + followingOperation + " SELECT s FROM tc";
                    final String parenthesisedQuery = "SELECT s FROM (SELECT s FROM ta " + unionOperation
                            + " SELECT s FROM tb) " + followingOperation + " SELECT s FROM tc";

                    assertQuery("SELECT * FROM (" + flatQuery + ") ORDER BY s")
                            .noLeakCheck().columnType(0, ColumnType.SYMBOL).returns(expected);
                    assertQuery("SELECT * FROM (" + parenthesisedQuery + ") ORDER BY s")
                            .noLeakCheck().columnType(0, ColumnType.SYMBOL).returns(expected);
                }
            }
        });
    }

    @Test
    public void testUnionOfSymbolColumnsInsertIntoTypedTarget() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE ta (s SYMBOL)");
            execute("CREATE TABLE tb (s SYMBOL)");
            execute("INSERT INTO ta VALUES ('a'), (NULL)");
            execute("INSERT INTO tb VALUES ('b'), ('a')");
            execute("CREATE TABLE t_str (s STRING)");
            execute("CREATE TABLE t_varchar (s VARCHAR)");
            execute("CREATE TABLE t_sym (s SYMBOL)");

            // Regression guard: pin the union SOURCE type. The target-table assertions below pass
            // even with re-symbolisation reverted (target types are fixed and the values round-trip),
            // so this SYMBOL assertion is the one that fails when the fix regresses.
            assertQuery("SELECT s FROM ta UNION ALL SELECT s FROM tb")
                    .noLeakCheck().columnType(0, ColumnType.SYMBOL).noRandomAccess().expectSize()
                    .returns("s\na\n\nb\na\n");

            // The union result is now SYMBOL, so INSERT ... SELECT routes through the SYMBOL-source
            // row copier into each target type. Values, including a NULL symbol, must round-trip.
            execute("INSERT INTO t_str SELECT s FROM ta UNION ALL SELECT s FROM tb");
            execute("INSERT INTO t_varchar SELECT s FROM ta UNION ALL SELECT s FROM tb");
            execute("INSERT INTO t_sym SELECT s FROM ta UNION ALL SELECT s FROM tb");

            assertQuery("SELECT s FROM t_str").noLeakCheck().columnType(0, ColumnType.STRING).expectSize().returns("s\na\n\nb\na\n");
            assertQuery("SELECT s FROM t_varchar").noLeakCheck().columnType(0, ColumnType.VARCHAR).expectSize().returns("s\na\n\nb\na\n");
            assertQuery("SELECT s FROM t_sym").noLeakCheck().columnType(0, ColumnType.SYMBOL).expectSize().returns("s\na\n\nb\na\n");
            // The NULL symbol survived as NULL on the SYMBOL target, not as an empty string.
            assertQuery("SELECT count(*) c FROM t_sym WHERE s IS NULL").noLeakCheck().noRandomAccess().expectSize().returns("c\n1\n");
        });
    }

    @Test
    public void testUnionOfSymbolColumnsInsertIntoWalTypedTarget() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE ta (s SYMBOL, ts TIMESTAMP)");
            execute("CREATE TABLE tb (s SYMBOL, ts TIMESTAMP)");
            execute("INSERT INTO ta VALUES ('a', 1::TIMESTAMP), (NULL, 2::TIMESTAMP)");
            execute("INSERT INTO tb VALUES ('b', 3::TIMESTAMP), ('a', 4::TIMESTAMP)");
            execute("CREATE TABLE t_str (s STRING, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE t_varchar (s VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("CREATE TABLE t_sym (s SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");

            // Regression guard: pin the union SOURCE type. The target-table assertions below pass
            // even with re-symbolisation reverted (target types are fixed and the values round-trip),
            // so this SYMBOL assertion is the one that fails when the fix regresses.
            assertQuery("SELECT s FROM (SELECT s, ts FROM ta UNION ALL SELECT s, ts FROM tb) ORDER BY ts")
                    .noLeakCheck().columnType(0, ColumnType.SYMBOL).expectSize()
                    .returns("s\na\n\nb\na\n");

            // Exercise each SYMBOL-source WAL row-copy conversion, then apply all three
            // target WALs before checking their persisted types and values.
            execute("INSERT INTO t_str SELECT s, ts FROM ta UNION ALL SELECT s, ts FROM tb");
            execute("INSERT INTO t_varchar SELECT s, ts FROM ta UNION ALL SELECT s, ts FROM tb");
            execute("INSERT INTO t_sym SELECT s, ts FROM ta UNION ALL SELECT s, ts FROM tb");
            drainWalQueue();

            assertQuery("SELECT s FROM t_str ORDER BY ts")
                    .noLeakCheck().columnType(0, ColumnType.STRING).expectSize().returns("s\na\n\nb\na\n");
            assertQuery("SELECT s FROM t_varchar ORDER BY ts")
                    .noLeakCheck().columnType(0, ColumnType.VARCHAR).expectSize().returns("s\na\n\nb\na\n");
            assertQuery("SELECT s FROM t_sym ORDER BY ts")
                    .noLeakCheck().columnType(0, ColumnType.SYMBOL).expectSize().returns("s\na\n\nb\na\n");
            assertQuery("SELECT count(*) c FROM t_str WHERE s IS NULL")
                    .noLeakCheck().noRandomAccess().expectSize().returns("c\n1\n");
            assertQuery("SELECT count(*) c FROM t_varchar WHERE s IS NULL")
                    .noLeakCheck().noRandomAccess().expectSize().returns("c\n1\n");
            assertQuery("SELECT count(*) c FROM t_sym WHERE s IS NULL")
                    .noLeakCheck().noRandomAccess().expectSize().returns("c\n1\n");
        });
    }

    @Test
    public void testUnionOfSymbolColumnsJoinKey() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE ta (s SYMBOL)");
            execute("CREATE TABLE tb (s SYMBOL)");
            execute("CREATE TABLE dim (s SYMBOL, label STRING)");
            execute("INSERT INTO ta VALUES ('a'), ('b')");
            execute("INSERT INTO tb VALUES ('c')");
            execute("INSERT INTO dim VALUES ('a', 'AA'), ('c', 'CC')");

            // The symbol union column is used as a join key. A non-static symbol join key is
            // compared as a string, so it matches dim rows drawn from both union branches.
            assertQuery("SELECT u.s, d.label FROM (ta UNION ALL tb) u JOIN dim d ON u.s = d.s ORDER BY u.s")
                    .noLeakCheck().columnType(0, ColumnType.SYMBOL)
                    .returns("s\tlabel\na\tAA\nc\tCC\n");
        });
    }

    @Test
    public void testUnionOfSymbolColumnsMixedSourcesPreferKeyAccess() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tab (s SYMBOL)");
            execute("INSERT INTO tab VALUES ('stored')");

            try (RecordCursorFactory factory = select("""
                    SELECT s FROM tab
                    UNION ALL
                    SELECT x::STRING::SYMBOL s FROM long_sequence(2)
                    """)) {
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    final SymbolTable symbolTable = cursor.getSymbolTable(0);
                    Assert.assertTrue(symbolTable.supportsKeyValueAccess());
                    Assert.assertTrue(cursor.newSymbolTable(0).supportsKeyValueAccess());

                    final Record record = cursor.getRecord();
                    final String[] expected = {"stored", "1", "2"};
                    for (String value : expected) {
                        Assert.assertTrue(cursor.hasNext());
                        TestUtils.assertEquals(value, symbolTable.valueOf(record.getInt(0)));
                    }
                    Assert.assertFalse(cursor.hasNext());
                }
            }
        });
    }

    @Test
    public void testUnionOfSymbolColumnsNullReadsBackAsNull() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE ta (s SYMBOL)");
            execute("CREATE TABLE tb (s SYMBOL)");
            execute("INSERT INTO ta VALUES ('a'), (NULL), ('')");
            execute("INSERT INTO tb VALUES ('b'), ('')");

            // A NULL symbol survives re-symbolisation as a real NULL while actual empty symbols
            // from both branches retain one shared, non-null dictionary key. The predicates
            // disambiguate the three blank cells in the printed result.
            assertQuery("SELECT s FROM ta UNION ALL SELECT s FROM tb")
                    .noLeakCheck().columnType(0, ColumnType.SYMBOL).noRandomAccess().expectSize()
                    .returns("s\na\n\n\nb\n\n");
            assertQuery("SELECT count(*) c FROM (SELECT s FROM ta UNION ALL SELECT s FROM tb) WHERE s IS NULL")
                    .noLeakCheck().noRandomAccess().expectSize().returns("c\n1\n");
            assertQuery("SELECT count(*) c FROM (SELECT s FROM ta UNION ALL SELECT s FROM tb) WHERE s = ''")
                    .noLeakCheck().noRandomAccess().expectSize().returns("c\n2\n");
        });
    }

    @Test
    public void testUnionOfSymbolColumnsPartialMask() throws Exception {
        assertMemoryLeak(() -> {
            // s1 is SYMBOL on every branch and is re-symbolised; s2 is SYMBOL on only one branch
            // and stays STRING. Only the all-SYMBOL columns come back SYMBOL.
            execute("CREATE TABLE ta (s1 SYMBOL, s2 SYMBOL)");
            execute("CREATE TABLE tb (s1 SYMBOL, s2 STRING)");
            execute("INSERT INTO ta VALUES ('a', 'p')");
            execute("INSERT INTO tb VALUES ('b', 'q')");
            assertQuery("SELECT s1, s2 FROM ta UNION ALL SELECT s1, s2 FROM tb")
                    .noLeakCheck().columnType(0, ColumnType.SYMBOL).columnType(1, ColumnType.STRING)
                    .noRandomAccess().expectSize()
                    .returns("s1\ts2\na\tp\nb\tq\n");

            // When every column is SYMBOL on every branch, all of them come back SYMBOL.
            execute("CREATE TABLE tc (s1 SYMBOL, s2 SYMBOL)");
            execute("CREATE TABLE td (s1 SYMBOL, s2 SYMBOL)");
            execute("INSERT INTO tc VALUES ('a', 'p')");
            execute("INSERT INTO td VALUES ('b', 'q')");
            assertQuery("SELECT s1, s2 FROM tc UNION ALL SELECT s1, s2 FROM td")
                    .noLeakCheck().columnType(0, ColumnType.SYMBOL).columnType(1, ColumnType.SYMBOL)
                    .noRandomAccess().expectSize()
                    .returns("s1\ts2\na\tp\nb\tq\n");
        });
    }

    @Test
    public void testUnionOfSymbolColumnsProjectionRequiresSerialBase() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE ta (s SYMBOL)");
            execute("CREATE TABLE tb (s SYMBOL)");

            // maybeResymboliseUnion refuses to wrap a base reporting any of the three
            // parallel-capable flags - "union symbol projection requires a serial base cursor" -
            // because the re-symbolising function holds a lazily built, non-thread-safe dictionary
            // that a worker cloning the projection would read half-formed. No set factory overrides
            // those methods, so the guard is dead code today. Make one of them report true and this
            // test does not merely fail an assertion - compilation itself raises the guard's own
            // CairoException, because the query below is exactly the shape that reaches it. So this
            // pins the guard's precondition without a test seam - the guard runs the moment its
            // trigger exists. Deleting the guard body alone still leaves these assertions. Both
            // union factories are covered - UNION ALL builds UnionAllRecordCursorFactory and a
            // distinct UNION builds UnionRecordCursorFactory. The third construction site, a union
            // finalised ahead of an EXCEPT, cannot be reached this way: a set factory does not
            // expose its inputs through getBaseFactory(), so that projection is not walkable from
            // the compiled tree. testUnionOfSymbolColumnsFollowedByNonUnionSetOperation pins that
            // shape instead, through the SYMBOL result type the projection is what produces.
            assertSerialProjectionBase("SELECT s FROM ta UNION ALL SELECT s FROM tb");
            assertSerialProjectionBase("SELECT s FROM ta UNION SELECT s FROM tb");
        });
    }

    @Test
    public void testUnionOfSymbolColumnsSampleByFill() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE ta (s SYMBOL, v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE tb (s SYMBOL, v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY");
            // ta holds the earlier hour and tb the later one, so UNION ALL (ta rows then tb rows) is
            // already ordered by ts - the order SAMPLE BY requires from its input.
            execute("INSERT INTO ta VALUES ('a', 1, '2024-01-01T00:00:00.000000Z'), ('a', 2, '2024-01-01T00:30:00.000000Z')");
            execute("INSERT INTO tb VALUES ('a', 4, '2024-01-01T02:00:00.000000Z')");

            // SAMPLE BY ... FILL(...) over a union symbol key routes through the fill cursor factory.
            // The empty 01:00 bucket is filled with NULL; the symbol key stays SYMBOL across the fill.
            assertQuery("SELECT ts, s, sum(v) sm FROM (SELECT s, v, ts FROM ta UNION ALL SELECT s, v, ts FROM tb) timestamp(ts) SAMPLE BY 1h FILL(NULL)")
                    .noLeakCheck().timestamp("ts").noRandomAccess().columnType(1, ColumnType.SYMBOL)
                    .returns("ts\ts\tsm\n2024-01-01T00:00:00.000000Z\ta\t3\n2024-01-01T01:00:00.000000Z\ta\tnull\n2024-01-01T02:00:00.000000Z\ta\t4\n");
        });
    }

    @Test
    public void testUnionOfSymbolColumnsScalarFunctions() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE ta (s SYMBOL)");
            execute("CREATE TABLE tb (s SYMBOL)");
            execute("INSERT INTO ta VALUES ('apple'), (NULL), ('')");
            execute("INSERT INTO tb VALUES ('banana'), ('avocado')");

            // A union symbol is non-static, so LIKE, IN, ~ (regexp) and switch() all resolve it
            // through the string path. Each must still work end to end over the re-symbolised column,
            // which stays SYMBOL through the filter and ORDER BY.
            assertQuery("SELECT s FROM (ta UNION ALL tb) WHERE s LIKE 'a%' ORDER BY s")
                    .noLeakCheck().columnType(0, ColumnType.SYMBOL)
                    .returns("s\napple\navocado\n");
            assertQuery("SELECT s FROM (ta UNION ALL tb) WHERE s IN ('apple', 'banana') ORDER BY s")
                    .noLeakCheck().columnType(0, ColumnType.SYMBOL)
                    .returns("s\napple\nbanana\n");
            assertQuery("SELECT s FROM (ta UNION ALL tb) WHERE s ~ '^a' ORDER BY s")
                    .noLeakCheck().columnType(0, ColumnType.SYMBOL)
                    .returns("s\napple\navocado\n");
            // switch() classifies by the string value; an unmatched value (avocado) hits the default.
            assertQuery("SELECT s, switch(s, 'apple', 'A', 'banana', 'B', 'Z') k FROM (ta UNION ALL tb) WHERE s IN ('apple', 'avocado', 'banana') ORDER BY s")
                    .noLeakCheck().columnType(0, ColumnType.SYMBOL)
                    .returns("s\tk\napple\tA\navocado\tZ\nbanana\tB\n");
        });
    }

    @Test
    public void testUnionOfSymbolColumnsSkipRowsTranslatesNativeKeyFromSecondSource() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE ta (s SYMBOL, v INT)");
            execute("CREATE TABLE tb (s SYMBOL)");
            // ta's full dictionary assigns native key 1 to 'wrong', although the filter exposes
            // only key 0. tb assigns the same native key 1 to 'keep'. Skipping the sole visible ta
            // row and tb's first row lands directly on 'keep', without a preceding hasNext() that
            // could update the projection's source tracker through the ordinary A-to-B transition.
            execute("INSERT INTO ta VALUES ('a', 1), ('wrong', 0)");
            execute("INSERT INTO tb VALUES ('drop'), ('keep')");

            try (RecordCursorFactory factory = select(
                    "SELECT s FROM ta WHERE v = 1 UNION ALL SELECT s FROM tb"
            )) {
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    final RecordCursor.Counter counter = new RecordCursor.Counter();
                    counter.set(2);
                    cursor.skipRows(counter, RecordCursor.UNBOUNDED_ROW_COUNT);
                    Assert.assertEquals(0, counter.get());

                    final SymbolTable resultTable = cursor.getSymbolTable(0);
                    final Record record = cursor.getRecord();
                    Assert.assertTrue(cursor.hasNext());
                    TestUtils.assertEquals("keep", resultTable.valueOf(record.getInt(0)));
                    Assert.assertFalse(cursor.hasNext());
                }
            }
        });
    }

    @Test
    public void testUnionOfSymbolColumnsStatefulSourceResolvesKeyAndTextAlike() throws Exception {
        // list() and the rnd_symbol_* generators draw a fresh value on EVERY accessor call, so
        // getInt() and getSymbol() on one row are two independent draws. The projection reads the
        // key off the leg record and the text through the union, so without memoization a row's
        // key resolves to a different value than the row's own text - silently, and differently
        // over QWP (key path) than over HTTP (text path). Memoizing pins one draw per row.
        // The union column was STRING before it was re-symbolised, so there was only ever one
        // read path and nothing to disagree.
        allowFunctionMemoization();
        assertMemoryLeak(() -> {
            assertUnionKeyResolvesToRowText(
                    "SELECT list('a','b','c') s FROM long_sequence(6)" +
                            " UNION ALL SELECT list('x','y','z') s FROM long_sequence(6)"
            );
            assertUnionKeyResolvesToRowText(
                    "SELECT rnd_symbol('a','b','c') s FROM long_sequence(16)" +
                            " UNION ALL SELECT rnd_symbol('x','y','z') s FROM long_sequence(16)"
            );
            assertUnionKeyResolvesToRowText(
                    "SELECT rnd_symbol_weighted('a', 2.5, 'b', 1.0) s FROM long_sequence(16)" +
                            " UNION ALL SELECT rnd_symbol_weighted('x', 2.5, 'y', 1.0) s FROM long_sequence(16)"
            );
            assertUnionKeyResolvesToRowText(
                    "SELECT rnd_symbol_zipf('a','b','c', 2.0) s FROM long_sequence(16)" +
                            " UNION ALL SELECT rnd_symbol_zipf('x','y','z', 2.0) s FROM long_sequence(16)"
            );
            assertUnionKeyResolvesToRowText(
                    "SELECT rnd_symbol_zipf(5, 1.5) s FROM long_sequence(16)" +
                            " UNION ALL SELECT rnd_symbol_zipf(5, 1.5) s FROM long_sequence(16)"
            );
        });
    }

    @Test
    public void testUnionOfSymbolColumnsTranslatesNativeKeysAcrossThreeSources() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE ta (s SYMBOL)");
            execute("CREATE TABLE tb (s SYMBOL)");
            execute("CREATE TABLE tc (s SYMBOL)");
            // Every leg assigns native key 0, each to different text, and every leg also carries
            // 'a'. A flat three-leg chain nests the set cursors, so bindSymbolSourceTracker has to
            // recurse and hand each leaf its own index. Were two leaves to share one translation
            // cache, the later leg's key 0 would resolve to the earlier leg's text.
            execute("INSERT INTO ta VALUES ('a'), ('a')");
            execute("INSERT INTO tb VALUES ('b'), ('a')");
            execute("INSERT INTO tc VALUES ('c'), ('a')");

            final String sql = "SELECT s FROM ta UNION ALL SELECT s FROM tb UNION ALL SELECT s FROM tc";
            try (RecordCursorFactory factory = select(sql)) {
                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    final SymbolTable resultTable = cursor.getSymbolTable(0);
                    final Record record = cursor.getRecord();
                    // Read keys, not text: getSymA() serves a re-symbolised column straight off the
                    // base record, so only the integer path exercises the per-source translation.
                    final String[] expected = {"a", "a", "b", "a", "c", "a"};
                    final int[] keys = new int[expected.length];
                    for (int i = 0; i < expected.length; i++) {
                        Assert.assertTrue(cursor.hasNext());
                        keys[i] = record.getInt(0);
                        TestUtils.assertEquals(expected[i], resultTable.valueOf(keys[i]));
                    }
                    Assert.assertFalse(cursor.hasNext());

                    // 'a' arrives under a different native key in each leg yet merges to one key.
                    Assert.assertEquals(keys[0], keys[1]);
                    Assert.assertEquals(keys[0], keys[3]);
                    Assert.assertEquals(keys[0], keys[5]);
                    // Distinct text never collides.
                    Assert.assertNotEquals(keys[0], keys[2]);
                    Assert.assertNotEquals(keys[0], keys[4]);
                    Assert.assertNotEquals(keys[2], keys[4]);
                }
            }
        });
    }

    @Test
    public void testUnionOfSymbolColumnsTranslatesNativeKeysPerSource() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE ta (s SYMBOL, v LONG)");
            execute("CREATE TABLE tb (s SYMBOL, v LONG)");
            // Both source dictionaries assign key 0, but to different text. The second row
            // in tb then reuses ta's text under a different native key.
            execute("INSERT INTO ta VALUES ('a', 1), ('a', 2)");
            execute("INSERT INTO tb VALUES ('b', 3), ('a', 4)");

            try (RecordCursorFactory factory = select("SELECT s, v FROM ta UNION ALL SELECT s, v FROM tb")) {
                // UnionSymbolCastRecordCursorFactory is LEGACY's union projection; BATCH handles union symbol dictionaries natively.
                if (sqlExecutionContext.getQueryEngine() != QueryEngine.BATCH) {
                    final UnionSymbolCastRecordCursorFactory projection = findUnionSymbolCastFactory(factory);
                    Assert.assertNotNull(projection);
                    Assert.assertEquals(
                            "only the SYMBOL column should have a projection function",
                            1,
                            projection.getFunctions().size()
                    );
                    // The projection must stay off every parallel path: a worker that cloned or
                    // snapshotted it would read a half-built, non-thread-safe dictionary.
                    Assert.assertFalse(projection.supportsPageFrameCursor());
                    Assert.assertFalse(projection.supportsTimeFrameCursor());
                }

                try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                    final SymbolTable resultTable = cursor.getSymbolTable(0);
                    Assert.assertTrue(resultTable.supportsKeyValueAccess());
                    final Record record = cursor.getRecord();

                    Assert.assertTrue(cursor.hasNext());
                    final int aKey = record.getInt(0);
                    TestUtils.assertEquals("a", resultTable.valueOf(aKey));
                    Assert.assertTrue(cursor.hasNext());
                    Assert.assertEquals(aKey, record.getInt(0));
                    Assert.assertTrue(cursor.hasNext());
                    final int bKey = record.getInt(0);
                    Assert.assertNotEquals(aKey, bKey);
                    TestUtils.assertEquals("b", resultTable.valueOf(bKey));
                    Assert.assertTrue(cursor.hasNext());
                    Assert.assertEquals(aKey, record.getInt(0));
                    Assert.assertFalse(cursor.hasNext());

                    // Rewinding preserves both merged keys and the per-source translations.
                    cursor.toTop();
                    Assert.assertTrue(cursor.hasNext());
                    Assert.assertEquals(aKey, record.getInt(0));
                }
            }
        });
    }

    @Test
    public void testUnionOfSymbolColumnsWindowPartitionBy() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE ta (s SYMBOL, v LONG)");
            execute("CREATE TABLE tb (s SYMBOL, v LONG)");
            execute("INSERT INTO ta VALUES ('a', 1), ('b', 2)");
            execute("INSERT INTO tb VALUES ('a', 3), ('c', 4)");

            // A window function partitions by the re-symbolised union column; the two 'a'
            // rows (one per branch) share a partition, so row_number numbers them 1,2.
            assertQuery("SELECT s, row_number() OVER (PARTITION BY s ORDER BY v) rn FROM (ta UNION ALL tb) ORDER BY s, v")
                    .noLeakCheck().columnType(0, ColumnType.SYMBOL).expectSize()
                    .returns("s\trn\na\t1\na\t2\nb\t1\nc\t1\n");
        });
    }

    @Test
    public void testUtf8TableName() throws Exception {
        assertMemoryLeak(
                () -> {
                    execute("create TABLE 'привет от штиблет' (f0 STRING, штиблет STRING, f2 STRING);");
                    assertQuery("select id,table_name,designatedTimestamp,partitionBy,maxUncommittedRows,o3MaxLag from tables()")
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .returns("""
                                    id\ttable_name\tdesignatedTimestamp\tpartitionBy\tmaxUncommittedRows\to3MaxLag
                                    1\tпривет от штиблет\t\tNONE\t1000\t300000000
                                    """);

                    assertQuery("show columns from 'привет от штиблет'")
                            .noLeakCheck()
                            .noRandomAccess()
                            .returns("""
                                    column\ttype\tindexed\tindexBlockCapacity\tsymbolCached\tsymbolCapacity\tsymbolTableSize\tdesignated\tupsertKey\tindexType\tindexInclude
                                    f0\tSTRING\tfalse\t0\tfalse\t0\t0\tfalse\tfalse\t\t
                                    штиблет\tSTRING\tfalse\t0\tfalse\t0\t0\tfalse\tfalse\t\t
                                    f2\tSTRING\tfalse\t0\tfalse\t0\t0\tfalse\tfalse\t\t
                                    """);
                }
        );
    }

    @Test
    public void testVectorAggregateOnSparsePartitions() throws Exception {
        final String expected = "a\tk\n";

        assertQuery("x where 1 = 0")
                .ddl("create table x as " +
                        "(" +
                        "select" +
                        " rnd_double(0)*100 a," +
                        " timestamp_sequence(0, (x/100) * 1000000*60*60*24*2 + (x%100)) k" +
                        " from" +
                        " long_sequence(120)" +
                        ") timestamp(k) partition by DAY")
                .timestamp("k")
                .expectSize()
                .returns(expected);
    }

    @Test
    public void testVectorKeyedSumAvgDoubleRndColumnWithNullsParallel() throws Exception {
        final AtomicBoolean running = new AtomicBoolean(true);
        final SOCountDownLatch haltLatch = new SOCountDownLatch(1);
        final GroupByVectorAggregateJob job = new GroupByVectorAggregateJob(engine.getMessageBus());
        new Thread(() -> {
            while (running.get()) {
                job.run();
            }
            haltLatch.countDown();
        }).start();

        try {
            assertQuery("select k, round(avg(c), 7) avg, round(sum(c), 6) sum from x order by k")
                    .ddl("create table x as (select (x%5)::int k, rnd_int(0,100,2) a, rnd_double(2) b, rnd_double(2) c, rnd_int() d from long_sequence(2000000))")
                    .expectSize()
                    .returns("""
                            k\tavg\tsum
                            0\t0.5007027\t166978.839049
                            1\t0.5001209999999999\t166570.310699
                            2\t0.5006841\t167117.823216
                            3\t0.5005191\t167086.78959899998
                            4\t0.49972479999999997\t166716.674725
                            """);
        } finally {
            running.set(false);
            haltLatch.await();
        }
    }

    @Test
    public void testVectorSumAvgDoubleRndColumnWithNulls() throws Exception {
        assertQuery("select avg(c),sum(c) from x")
                .ddl("create table x as (select rnd_int(0,100,2) a, rnd_double(2) b, rnd_double(2) c, rnd_int() d from long_sequence(42))")
                .noRandomAccess()
                .expectSize()
                .returns("""
                        avg\tsum
                        0.49811606109211604\t17.932178199316176
                        """);
    }

    @Test
    public void testVectorSumAvgDoubleRndColumnWithNullsParallel() throws Exception {
        final AtomicBoolean running = new AtomicBoolean(true);
        final SOCountDownLatch haltLatch = new SOCountDownLatch(1);
        final GroupByVectorAggregateJob job = new GroupByVectorAggregateJob(engine.getMessageBus());
        new Thread(() -> {
            while (running.get()) {
                job.run();
            }
            haltLatch.countDown();
        }).start();

        try {
            assertQuery("select round(avg(c), 7) avg, round(sum(c), 6) sum from x")
                    .ddl("create table x as (select rnd_int(0,100,2) a, rnd_double(2) b, rnd_double(2) c, rnd_int() d from long_sequence(2000000))")
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            avg\tsum
                            0.5003504\t834470.437288
                            """);
        } finally {
            running.set(false);
            haltLatch.await();
        }
    }

    @Test
    public void testVectorSumDoubleAndIntWithNulls() throws Exception {
        assertQuery("select sum(a),round(sum(b),5) sum1 from x")
                .ddl("create table x as (select rnd_int(0,100,2) a, rnd_double(2) b from long_sequence(1000035L))")
                .noRandomAccess()
                .expectSize()
                .returns("""
                        sum\tsum1
                        41676799\t416969.81549
                        """);
    }

    @Test
    public void testVirtualColumnOrderedByCastTimestampKeepsNoTimestamp() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE vc_ts (ts TIMESTAMP, v LONG) TIMESTAMP(ts)");
            execute("INSERT INTO vc_ts VALUES (1, 10), (2, 20)");
            assertQuery("SELECT ts::LONG AS t, v FROM vc_ts ORDER BY t")
                    .expectSize()
                    .returns("t\tv\n1\t10\n2\t20\n");
        });
    }

    @Test
    public void testVirtualColumnKeepsDateaddTimestampOnlyForFixedDurationUnits() throws Exception {
        // Months and years clamp the day of month, so a dateadd() over the base timestamp follows the
        // base row order only for the units that add a fixed duration. The loop takes the units from
        // the timestamp drivers, so a unit added to getAddMethod() fails here until the code generator
        // classifies it.
        assertMemoryLeak(() -> {
            execute("CREATE TABLE micros (ts TIMESTAMP) TIMESTAMP(ts)");
            execute("CREATE TABLE nanos (ts TIMESTAMP_NS) TIMESTAMP(ts)");
            final TimestampDriver[] drivers = {MicrosTimestampDriver.INSTANCE, NanosTimestampDriver.INSTANCE};
            final String[] tables = {"micros", "nanos"};
            for (int i = 0; i < tables.length; i++) {
                int unitCount = 0;
                for (char unit = 0; unit < 128; unit++) {
                    if (drivers[i].getAddMethod(unit) == null) {
                        continue;
                    }
                    unitCount++;
                    final boolean isCalendarUnit = unit == 'M' || unit == 'y';
                    try (RecordCursorFactory factory = select("SELECT dateadd('" + unit + "', 1, ts) x FROM " + tables[i])) {
                        Assert.assertEquals(
                                "unit=" + unit + ", table=" + tables[i],
                                isCalendarUnit ? -1 : 0,
                                factory.getMetadata().getTimestampIndex()
                        );
                    }
                }
                // n, u, U, T, s, m, h, H, d, w, M, y
                Assert.assertEquals(12, unitCount);
            }
        });
    }

    @Test
    public void testVirtualColumnWithDateaddTimestampMetadata() throws Exception {
        // Test that when using dateadd on timestamp column, the result metadata has correct timestamp
        // even without explicit timestamp(ts) clause
        assertMemoryLeak(() -> {
            execute("create table trades (timestamp TIMESTAMP, price DOUBLE, amount DOUBLE) timestamp(timestamp) partition by DAY");
            execute("insert into trades values ('2022-01-15T12:00:00.000000Z', 100.0, 10.0)");
            execute("insert into trades values ('2022-06-15T12:00:00.000000Z', 150.0, 20.0)");

            // Query with dateadd but without explicit timestamp(ts) clause
            try (
                    RecordCursorFactory factory = select("SELECT dateadd('h', -1, timestamp) as ts, price FROM trades");
                    RecordCursor cursor = factory.getCursor(sqlExecutionContext)
            ) {
                RecordMetadata metadata = factory.getMetadata();
                // Verify timestamp index is set to the 'ts' column (index 0)
                Assert.assertEquals("Expected timestamp index to be 0 (ts column)", 0, metadata.getTimestampIndex());

                // Also verify data is correct
                Record record = cursor.getRecord();
                Assert.assertTrue(cursor.hasNext());
                // First row: 2022-01-15T12:00:00 - 1h = 2022-01-15T11:00:00 = 1642244400000000 microseconds
                Assert.assertEquals(100.0, record.getDouble(1), 0.001);
            }
        });
    }

    @Test
    public void testVirtualColumns() throws Exception {
        assertQuery("select a,a1,b,c,d+e,f1,f,g,h,i,j,j1,k,l,m from x")
                .ddl("create table x as (" +
                        "select" +
                        "  rnd_int() a1," +
                        " rnd_int(0, 30, 2) a," +
                        " rnd_boolean() b," +
                        " rnd_str(3,3,2) c," +
                        " rnd_double(2) d," +
                        " rnd_float(2) e," +
                        " rnd_short(10,1024) f," +
                        " rnd_short() f1," +
                        " rnd_date(to_date('2015', 'yyyy'), to_date('2016', 'yyyy'), 2) g," +
                        " rnd_timestamp(to_timestamp('2015', 'yyyy'), to_timestamp('2016', 'yyyy'), 2) h," +
                        " rnd_symbol(4,4,4,2) i," +
                        " rnd_long(100,200,2) j," +
                        " rnd_long() j1," +
                        " timestamp_sequence(0, 1000000000) k," +
                        " rnd_byte(2,50) l," +
                        " rnd_bin(10, 20, 2) m" +
                        " from long_sequence(20)" +
                        ")  timestamp(k) partition by DAY")
                .timestamp("k")
                .expectSize()
                .returns("""
                        a\ta1\tb\tc\tcolumn\tf1\tf\tg\th\ti\tj\tj1\tk\tl\tm
                        null\t1569490116\tfalse\t\tnull\t-1593\t428\t2015-04-04T16:34:47.226Z\t\t\t185\t7039584373105579285\t1970-01-01T00:00:00.000000Z\t4\t00000000 af 19 c4 95 94 36 53 49 b4 59 7e
                        10\t1253890363\tfalse\tXYS\t0.7704700589519898\t-1379\t881\t\t2015-03-04T23:08:35.722465Z\tHYRX\t188\t-4986232506486815364\t1970-01-01T00:16:40.000000Z\t50\t00000000 42 fc 31 79 5f 8b 81 2b 93 4d 1a 8e 78 b5
                        27\t-1819240775\ttrue\tGOO\t0.9619284627798701\t-9039\t97\t2015-08-25T03:15:07.653Z\t2015-12-06T09:41:30.297134Z\tHYRX\t109\t571924429013198086\t1970-01-01T00:33:20.000000Z\t21\t
                        18\t-1201923128\ttrue\tUVS\t1.33671228760272\t-4379\t480\t2015-12-16T09:15:02.086Z\t2015-05-31T18:12:45.686366Z\tCPSW\tnull\t-6161552193869048721\t1970-01-01T00:50:00.000000Z\t27\t00000000 28 c7 84 47 dc d2 85 7f a5 b8 7b 4a 9d 46
                        null\t865832060\ttrue\t\t1.0924714088069454\t2508\t95\t\t2015-10-20T09:33:20.502524Z\t\tnull\t-3289070757475856942\t1970-01-01T01:06:40.000000Z\t40\t00000000 f2 3c ed 39 ac a8 3b a6 dc 3b 7d 2b e3 92 fe 69
                        00000010 38 e1
                        22\t1100812407\tfalse\tOVL\tnull\t-17778\t698\t2015-09-13T09:55:17.815Z\t\tCPSW\t182\t-8757007522346766135\t1970-01-01T01:23:20.000000Z\t23\t
                        18\t1677463366\tfalse\tMNZ\t0.4553238616179349\t18904\t533\t2015-05-13T23:13:05.262Z\t2015-05-10T00:20:17.926993Z\t\t175\t6351664568801157821\t1970-01-01T01:40:00.000000Z\t29\t00000000 5d d0 eb 67 44 a7 6a 71 34 e0 b0 e9 98 f7 67 62
                        00000010 28 60
                        4\t39497392\tfalse\tUOH\t0.20103057532254842\t14242\t652\t\t2015-05-24T22:09:55.175991Z\tVTJW\t141\t3527911398466283309\t1970-01-01T01:56:40.000000Z\t9\t00000000 d9 6f 04 ab 27 47 8f 23 3f ae 7c 9f 77 04 e9 0c
                        00000010 ea 4e ea 8b
                        10\t1545963509\tfalse\tNWI\t0.17574587273746023\t-29980\t356\t2015-09-12T14:33:11.105Z\t2015-08-06T04:51:01.526782Z\t\t168\t6380499796471875623\t1970-01-01T02:13:20.000000Z\t13\t00000000 54 52 d0 29 26 c5 aa da 18 ce 5f b2 8b 5c 54 90
                        4\t53462821\tfalse\tGOO\t0.17466147831286927\t-6087\t115\t2015-08-09T19:28:14.249Z\t2015-09-20T01:50:37.694867Z\tCPSW\t145\t-7212878484370155026\t1970-01-01T02:30:00.000000Z\t46\t
                        30\t-2139296159\tfalse\t\t0.7496385839123813\t21020\t299\t2015-12-30T22:10:50.759Z\t2015-01-19T15:54:44.696040Z\tHYRX\t105\t-3463832009795858033\t1970-01-01T02:46:40.000000Z\t38\t00000000 b8 07 b1 32 57 ff 9a ef 88 cb 4b
                        21\t-406528351\tfalse\tNLE\tnull\t21057\t968\t2015-10-17T07:20:26.881Z\t2015-06-02T13:00:45.180827Z\tPEHN\t102\t5360746485515325739\t1970-01-01T03:03:20.000000Z\t43\t
                        17\t415709351\tfalse\tGQZ\t1.1211986415260702\t18605\t581\t2015-03-04T06:48:42.194Z\t2015-08-14T15:51:23.307152Z\tHYRX\t185\t-5611837907908424613\t1970-01-01T03:20:00.000000Z\t19\t00000000 20 e2 37 f2 64 43 84 55 a0 dd 44 11 e2 a3 24 4e
                        00000010 44 a8 0d fe
                        19\t-1387693529\ttrue\tMCG\t1.317948686301329\t24206\t119\t2015-03-01T23:54:10.204Z\t2015-10-01T12:02:08.698373Z\t\t175\t3669882909701240516\t1970-01-01T03:36:40.000000Z\t12\t00000000 8f bb 2a 4b af 8f 89 df 35 8f da fe 33 98 80 85
                        00000010 20 53 3b 51
                        21\t346891421\tfalse\t\t1.571608691561916\t15084\t405\t2015-10-12T05:36:54.066Z\t2015-11-16T05:48:57.958190Z\tPEHN\t196\t-9200716729349404576\t1970-01-01T03:53:20.000000Z\t43\t
                        27\t263487884\ttrue\tHZQ\t1.5500996731772778\t31562\t834\t2015-08-04T00:55:25.323Z\t2015-07-25T18:26:42.499255Z\tHYRX\t128\t8196544381931602027\t1970-01-01T04:10:00.000000Z\t15\t00000000 71 76 bc 45 24 cd 13 00 7c fb 01 19 ca f2
                        9\t-1034870849\tfalse\tLSV\t1.3527049471700812\t-838\t110\t2015-08-17T23:50:39.534Z\t2015-03-17T03:23:26.126568Z\tHYRX\tnull\t-6929866925584807039\t1970-01-01T04:26:40.000000Z\t4\t00000000 4b fb 2d 16 f3 89 a3 83 64 de
                        26\t1848218326\ttrue\tSUW\t0.8474448752349815\t-3502\t854\t2015-04-04T20:55:02.116Z\t2015-11-23T07:46:10.570856Z\t\t145\t4290477379978201771\t1970-01-01T04:43:20.000000Z\t35\t00000000 6d 54 75 10 b3 4c 0e 8f f1 0c c5 60 b7 d1 5a
                        5\t-1496904948\ttrue\tDBZ\tnull\t5698\t764\t2015-02-06T02:49:54.147Z\t\t\tnull\t-3058745577013275321\t1970-01-01T05:00:00.000000Z\t19\t00000000 d4 ab be 30 fa 8d ac 3d 98 a0 ad 9a 5d
                        20\t856634079\ttrue\tRJU\t0.5646727582700282\t13505\t669\t2015-11-14T15:19:19.390Z\t\tVTJW\t134\t-3700177025310488849\t1970-01-01T05:16:40.000000Z\t3\t00000000 f8 a1 46 87 28 92 a3 9b e3 cb c2 64 8a b0 35 d8
                        00000010 ab 3f a1 f5
                        """);
    }

    @Test
    public void testVirtualColumnsSansTimestamp() throws Exception {
        assertQuery("select a,a1,b,c,d+e from x")
                .ddl("create table x as (" +
                        "select" +
                        " rnd_int() a1," +
                        " rnd_int(0, 30, 2) a," +
                        " rnd_boolean() b," +
                        " rnd_str(3,3,2) c," +
                        " rnd_double(2) d," +
                        " rnd_float(2) e," +
                        " rnd_short(10,1024) f," +
                        " rnd_short() f1," +
                        " rnd_date(to_date('2015', 'yyyy'), to_date('2016', 'yyyy'), 2) g," +
                        " rnd_timestamp(to_timestamp('2015', 'yyyy'), to_timestamp('2016', 'yyyy'), 2) h," +
                        " rnd_symbol(4,4,4,2) i," +
                        " rnd_long(100,200,2) j," +
                        " rnd_long() j1," +
                        " timestamp_sequence(0, 1000000000) k," +
                        " rnd_byte(2,50) l," +
                        " rnd_bin(10, 20, 2) m" +
                        " from long_sequence(20)" +
                        ")  timestamp(k) partition by DAY")
                .expectSize()
                .returns("""
                        a\ta1\tb\tc\tcolumn
                        null\t1569490116\tfalse\t\tnull
                        10\t1253890363\tfalse\tXYS\t0.7704700589519898
                        27\t-1819240775\ttrue\tGOO\t0.9619284627798701
                        18\t-1201923128\ttrue\tUVS\t1.33671228760272
                        null\t865832060\ttrue\t\t1.0924714088069454
                        22\t1100812407\tfalse\tOVL\tnull
                        18\t1677463366\tfalse\tMNZ\t0.4553238616179349
                        4\t39497392\tfalse\tUOH\t0.20103057532254842
                        10\t1545963509\tfalse\tNWI\t0.17574587273746023
                        4\t53462821\tfalse\tGOO\t0.17466147831286927
                        30\t-2139296159\tfalse\t\t0.7496385839123813
                        21\t-406528351\tfalse\tNLE\tnull
                        17\t415709351\tfalse\tGQZ\t1.1211986415260702
                        19\t-1387693529\ttrue\tMCG\t1.317948686301329
                        21\t346891421\tfalse\t\t1.571608691561916
                        27\t263487884\ttrue\tHZQ\t1.5500996731772778
                        9\t-1034870849\tfalse\tLSV\t1.3527049471700812
                        26\t1848218326\ttrue\tSUW\t0.8474448752349815
                        5\t-1496904948\ttrue\tDBZ\tnull
                        20\t856634079\ttrue\tRJU\t0.5646727582700282
                        """);
    }

    /**
     * Should not fail any more.
     */
    @Test
    public void testWithinClauseWithFilterAppliesBeforeLatest() throws Exception {
        configOverrideUseWithinLatestByOptimisation();

        assertQuery("select * from tab where geo within(#z) and x > 0 latest on ts partition by sym")
                .ddl("create table tab as " +
                        "(" +
                        " select  x, rnd_symbol('a', 'b') sym, rnd_geohash(10) geo, x::timestamp ts " +
                        " from long_sequence(20) " +
                        "), index(sym) timestamp(ts)")
                .timestamp("ts")
                .expectSize()
                .returns("""
                        x\tsym\tgeo\tts
                        10\ta\tzb\t1970-01-01T00:00:00.000010Z
                        19\tb\tz2\t1970-01-01T00:00:00.000019Z
                        """);
    }

    @Test
    public void testWithinClauseWithLatestByNonSymbolOrNonIndexedSymbolColumnFails() throws Exception {
        assertQuery("select * from tab where geo within(#zz) latest on ts partition by x")
                .ddl("create table tab as " +
                        "(" +
                        " select  x, " +
                        "         rnd_symbol('a', 'b') sym_idx, " +
                        "         rnd_symbol('c') sym_noidx, " +
                        "         rnd_geohash(10) geo, " +
                        "         x::timestamp ts " +
                        " from long_sequence(20) " +
                        "), index(sym_idx) timestamp(ts)")
                .timestamp("ts")
                .expectSize()
                .returns("x\tsym_idx\tsym_noidx\tgeo\tts\n");

        assertQuery("select * from tab where geo within(#zz) latest on ts partition by sym_idx, x")
                .timestamp("ts")
                .expectSize()
                .returns("x\tsym_idx\tsym_noidx\tgeo\tts\n");

        assertQuery("select * from tab where geo within(#zz) latest on ts partition by sym_noidx")
                .timestamp("ts")
                .expectSize()
                .returns("x\tsym_idx\tsym_noidx\tgeo\tts\n");

        assertQuery("select * from tab where geo within(#zz) latest on ts partition by sym_idx, sym_noidx")
                .timestamp("ts")
                .expectSize()
                .returns("x\tsym_idx\tsym_noidx\tgeo\tts\n");
    }

    @Test
    public void testWithinClauseWithTsFilter() throws Exception {
        assertQuery("select * " +
                "from t1 " +
                "where geo within(#zz) " +
                "and ts < '1970-01-01T00:00:00.000019Z' " +
                "latest on ts " +
                "partition by sym")
                .ddl("create table t1 as " +
                        "(" +
                        " select  x, rnd_symbol('a', 'b') sym, #zz as geo, x::timestamp ts " +
                        " from long_sequence(20) " +
                        "), index(sym) timestamp(ts) ")
                .timestamp("ts")
                .expectSize()
                .returns("""
                        x\tsym\tgeo\tts
                        17\ta\tzz\t1970-01-01T00:00:00.000017Z
                        18\tb\tzz\t1970-01-01T00:00:00.000018Z
                        """);
    }

    @Test
    public void testWithinClauseWithoutLatestByFails() throws Exception {
        assertQuery("select * from tab where geo within(#zz)")
                .ddl("create table tab as " +
                        "(" +
                        " select  x, rnd_symbol('a', 'b') sym, rnd_geohash(10) geo, x::timestamp ts " +
                        " from long_sequence(20) " +
                        "), index(sym) timestamp(ts)")
                .timestamp("ts")
                .returns("x\tsym\tgeo\tts\n");
    }

    @Test
    public void testWithinDoesNotThrowSegfaultWithEmptySymbolColumn() throws Exception {
        configOverrideUseWithinLatestByOptimisation();

        String ddlTrips = """
                CREATE TABLE trips (
                pickup_datetime TIMESTAMP,
                pickup_geohash GEOHASH(12c)
                ) timestamp(pickup_datetime)
                """;

        String dmlTrips = """
                INSERT INTO trips (pickup_datetime, pickup_geohash) VALUES\s
                    ('2009-01-01T00:00:00.000000Z', #dr5rsjutvshf),
                    ('2009-01-01T00:00:00.000000Z', #dr5ruy5ttnw1),
                    ('2009-01-01T00:00:02.000000Z', #dr5ruvkrr2fe),
                    ('2009-01-01T00:00:04.000000Z', #dr5reff6hu5e),
                    ('2009-01-01T00:00:07.000000Z', #dr5rshd6guzu),
                    ('2009-01-01T00:00:09.000000Z', #dr5rugk21jew),
                    ('2009-01-01T00:00:10.000000Z', #dr5ru7bhxxr7),
                    ('2009-01-01T00:00:13.000000Z', #dr5ruhv90nt3),
                    ('2009-01-01T00:00:15.000000Z', #dr5ru43qt65b),
                    ('2009-01-01T00:00:16.000000Z', #dr5rt6qwr9s8),
                    ('2009-01-01T00:00:17.000000Z', #dr5rvn6ccrhq),
                    ('2009-01-01T00:00:21.000000Z', #dr5rgcj30u1n),
                    ('2009-01-01T00:00:23.000000Z', #dr5rgbk02dxk),
                    ('2009-01-01T00:00:25.000000Z', #000000000000),
                    ('2009-01-01T00:00:25.000000Z', #s00000000000),
                    ('2009-01-01T00:00:27.000000Z', #dr5rutj2ty38),
                    ('2009-01-01T00:00:27.000000Z', #dr5rsncg1he5),
                    ('2009-01-01T00:00:27.000000Z', #dr5x1p1t86gx),
                    ('2009-01-01T00:00:28.000000Z', #dr5ruswebtne),
                    ('2009-01-01T00:00:29.000000Z', #dr5rsqhc82jq),
                    ('2009-01-01T00:00:29.000000Z', #dr5rzjybb9g4),
                    ('2009-01-01T00:00:29.000000Z', #dr7grdqzppp0),
                    ('2009-01-01T00:00:29.000000Z', #dr5rgbw8fxz6),
                    ('2009-01-01T00:00:30.000000Z', #dr5rsqqnccnz),
                    ('2009-01-01T00:00:30.000000Z', #dr5rtnj79c20),
                    ('2009-01-01T00:00:33.000000Z', #dr5rzjy9r094),
                    ('2009-01-01T00:00:36.000000Z', #dr5rvhfgw67v),
                    ('2009-01-01T00:00:37.000000Z', #dr5rsnpw997n),
                    ('2009-01-01T00:00:39.000000Z', #dr72h8hkt556),
                    ('2009-01-01T00:00:43.000000Z', #000000000000)
                """;

        assertMemoryLeak(() -> {
            execute(ddlTrips);
            execute(dmlTrips);
            execute("ALTER TABLE trips ADD COLUMN sym SYMBOL;");
            execute("ALTER TABLE trips ALTER COLUMN sym ADD INDEX;");
            drainWalQueue();

            String query = "trips WHERE pickup_geohash WITHIN (#dr5) LATEST ON pickup_datetime PARTITION BY sym;";

            // below will segfault
            assertQuery(query)
                    .timestamp("pickup_datetime")
                    .expectSize()
                    .returns("pickup_datetime\tpickup_geohash\tsym\n");
        });
    }

    private static boolean expectedUnionCastMatrixIsSymmetrical(int[][] expected) {
        int n = expected.length;

        // Check if the matrix is square
        for (int[] row : expected) {
            if (row.length != n) {
                System.err.println("Matrix is not square.");
                return false;
            }
        }

        boolean symmetrical = true;

        final IntFunction<String> fmtType = (int columnType) -> String.format("%d/%s", columnType, ColumnType.nameOf(columnType));

        for (int i = 0; i < n; i++) {
            // Check upper triangular vs lower triangular
            for (int j = 0; j < i; j++) {
                if (expected[i][j] != expected[j][i]) {
                    System.err.printf("* Discrepancy at `expected[%s][%s] == %s`, but `expected[%s][%s] == %s`\n",
                            fmtType.apply(i),
                            fmtType.apply(j),
                            fmtType.apply(expected[i][j]),
                            fmtType.apply(j),
                            fmtType.apply(i),
                            fmtType.apply(expected[j][i]));
                    symmetrical = false;
                }
            }
        }

        return symmetrical;
    }

    private static String printSqlOrError(CharSequence sql) {
        try {
            printSql(sql);
            return sink.toString();
        } catch (SqlException | CairoException | ImplicitCastException e) {
            return "[" + e.getPosition() + "] " + e.getFlyweightMessage();
        }
    }

    private static void setStrBinds(BindVariableService binds, String... values) throws SqlException {
        for (int i = 0; i < values.length; i++) {
            binds.setStr(i, values[i]);
        }
    }

    // the legacy engine opens, rewinds and closes the filter function of the query as its API demands; the batch engine
    // has functions of its own, which would count as well
    private void assertMatchCalls(String sql, @Nullable String timestamp, String expected) throws Exception {
        if (!isBatchEngine()) {
            TestMatchFunctionFactory.clear();
            assertQuery(sql).timestamp(timestamp).noLeakCheck().returns(expected);
            Assert.assertTrue(TestMatchFunctionFactory.assertAPI(sqlExecutionContext));
        }
    }

    private void createGeoHashTable(int chars) throws SqlException {
        execute(String.format("create table pos(time timestamp, uuid symbol, hash geohash(%dc))", chars) + ", index(uuid) timestamp(time) partition by DAY");

        execute("insert into pos values('2021-05-10T23:59:59.150000Z','XXX','f91t48s7')");
        execute("insert into pos values('2021-05-10T23:59:59.322000Z','ddd','bbqyzfp6')");
        execute("insert into pos values('2021-05-10T23:59:59.351000Z','bbb','9egcyrxq')");
        execute("insert into pos values('2021-05-10T23:59:59.439000Z','bbb','ewef1vk8')");
        execute("insert into pos values('2021-05-10T00:00:00.016000Z','aaa','vb2wg49h')");
        execute("insert into pos values('2021-05-10T00:00:00.042000Z','ccc','bft3gn89')");
        execute("insert into pos values('2021-05-10T00:00:00.055000Z','aaa','z6cf5j85')");
        execute("insert into pos values('2021-05-11T00:00:00.066000Z','ddd','vcunv6j7')");
        execute("insert into pos values('2021-05-11T00:00:00.072000Z','ccc','edez0n5y')");
        execute("insert into pos values('2021-05-11T00:00:00.074000Z','aaa','fds32zgc')");
        execute("insert into pos values('2021-05-11T00:00:00.083000Z','YYY','z31wzd5w')");
        execute("insert into pos values('2021-05-11T00:00:00.092000Z','ddd','v9nwc4ny')");
        execute("insert into pos values('2021-05-11T00:00:00.107000Z','ccc','f6yb1yx9')");
        execute("insert into pos values('2021-05-11T00:00:00.111000Z','ddd','bcnktpnw')");
        execute("insert into pos values('2021-05-11T00:00:00.123000Z','aaa','z3t2we5z')");
        execute("insert into pos values('2021-05-11T00:00:00.127000Z','aaa','bgn1yt4y')");
        execute("insert into pos values('2021-05-11T00:00:00.144000Z','aaa','fuetk3k6')");
        execute("insert into pos values('2021-05-12T00:00:00.167000Z','ccc','bchx5x14')");
        execute("insert into pos values('2021-05-12T00:00:00.167000Z','ZZZ','bbxwb5jj')");
        execute("insert into pos values('2021-05-12T00:00:00.186000Z','ZZZ','vepe7h62')");
        execute("insert into pos values('2021-05-12T00:00:00.241000Z','bbb','bchxpmmg')");
        execute("insert into pos values('2021-05-12T00:00:00.245000Z','ddd','f90z3bs5')");
        execute("insert into pos values('2021-05-12T00:00:00.247000Z','bbb','bftqreuh')");
        execute("insert into pos values('2021-05-12T00:00:00.295000Z','ddd','u2rqgy9s')");
        execute("insert into pos values('2021-05-12T00:00:00.304000Z','aaa','w23bhjd2')");
    }

    private void createRndGeoHashBitsTable() throws SqlException {
        execute(
                "create table x as (" +
                        "select" +
                        " cast(x as int) i," +
                        " rnd_symbol(113, 4, 4, 2) s," +
                        " timestamp_sequence(500000000000L,100000000L) ts," +
                        " rnd_geohash(3) bits3," +
                        " rnd_geohash(7) bits7," +
                        " rnd_geohash(9) bits9" +
                        " from long_sequence(10000)" +
                        "), index(s) timestamp (ts) partition by DAY"
        );
    }

    private void createRndGeoHashTable() throws SqlException {
        execute(
                "create table x as (" +
                        "select" +
                        " cast(x as int) i," +
                        " rnd_symbol(113, 4, 4, 2) s," +
                        " timestamp_sequence(500000000000L,100000000L) ts," +
                        " rnd_geohash(5) geo1," +
                        " rnd_geohash(15) geo2," +
                        " rnd_geohash(25) geo4," +
                        " rnd_geohash(40) geo8" +
                        " from long_sequence(10000)" +
                        "), index(s) timestamp (ts) partition by DAY"
        );
    }

    private void executeInsertStatement(double d) throws SqlException {
        String ddl = "insert into x (ds) values (" + d + ")";
        execute(ddl);
    }

    private void expectSqlResult(CharSequence expected, CharSequence query) throws Exception {
        assertQuery(query)
                .noLeakCheck()
                .timestamp("ts")
                .expectSize()
                .returns(expected);
    }

    private void testBindVariableInIndexedLookup(boolean indexed) throws Exception {
        assertMemoryLeak(() -> {
            execute("create TABLE 'alcatel_traffic_tmp' (" +
                    "deviceName SYMBOL capacity 1000" + (indexed ? " index, " : " , ") +
                    "time TIMESTAMP, " +
                    "slot SYMBOL, " +
                    "port SYMBOL, " +
                    "downStream DOUBLE, " +
                    "upStream DOUBLE" +
                    ") timestamp(time) partition by DAY");
            execute("create table src as (" +
                    "    select rnd_symbol(15000, 4,4,0) sym, " +
                    "           timestamp_sequence(0, 100000) ts, " +
                    "           rnd_double() val " +
                    "    from long_sequence(500)" +
                    ")");
            execute("insert into alcatel_traffic_tmp select sym, ts, sym, null, val, val from src");
            // =
            bindVariableService.clear();
            try (RecordCursorFactory lookupFactory = select("select * from alcatel_traffic_tmp where deviceName in $1")) {
                bindVariableService.setStr(0, "FKBW");
                try (RecordCursor cursor = lookupFactory.getCursor(sqlExecutionContext)) {
                    println(lookupFactory, cursor);
                    TestUtils.assertEquals(
                            """
                                    deviceName\ttime\tslot\tport\tdownStream\tupStream
                                    FKBW\t1970-01-01T00:00:02.300000Z\tFKBW\t\t0.04998168904446332\t0.04998168904446332
                                    """,
                            sink
                    );
                }
            }
            // !=
            bindVariableService.clear();
            try (RecordCursorFactory lookupFactory = select("select * from alcatel_traffic_tmp where deviceName != $1 and time < '1970-01-01T00:00:00.300000Z'")) {
                bindVariableService.setStr(0, "FKBW");
                try (RecordCursor cursor = lookupFactory.getCursor(sqlExecutionContext)) {
                    println(lookupFactory, cursor);
                    TestUtils.assertEquals(
                            """
                                    deviceName\ttime\tslot\tport\tdownStream\tupStream
                                    OQCN\t1970-01-01T00:00:00.000000Z\tOQCN\t\t0.004671510951376301\t0.004671510951376301
                                    MIWT\t1970-01-01T00:00:00.100000Z\tMIWT\t\t0.8736195736185558\t0.8736195736185558
                                    QUUG\t1970-01-01T00:00:00.200000Z\tQUUG\t\t0.6124307350390543\t0.6124307350390543
                                    """,
                            sink
                    );
                }
            }
        });
    }

    private void testBindVariableInLookupList(boolean indexed) throws Exception {
        assertMemoryLeak(() -> {
            execute("create TABLE 'alcatel_traffic_tmp' (" +
                    "deviceName SYMBOL capacity 1000" + (indexed ? " index, " : " , ") +
                    "time TIMESTAMP, " +
                    "slot SYMBOL, " +
                    "port SYMBOL, " +
                    "downStream DOUBLE, " +
                    "upStream DOUBLE" +
                    ") timestamp(time) partition by DAY");
            execute("create table src as (" +
                    "    select rnd_symbol(15000, 4,4,0) sym, " +
                    "           timestamp_sequence(0, 100000) ts, " +
                    "           rnd_double() val " +
                    "    from long_sequence(500)" +
                    ")");
            execute("insert into alcatel_traffic_tmp select sym, ts, sym, null, val, val from src");
            // in
            try (RecordCursorFactory lookupFactory = select("select * from alcatel_traffic_tmp where deviceName in ($1,$2)")) {
                bindVariableService.clear();
                bindVariableService.setStr(0, "FKBW");
                bindVariableService.setStr(1, "SHRI");
                try (RecordCursor cursor = lookupFactory.getCursor(sqlExecutionContext)) {
                    println(lookupFactory, cursor);
                    TestUtils.assertEquals(
                            """
                                    deviceName\ttime\tslot\tport\tdownStream\tupStream
                                    FKBW\t1970-01-01T00:00:02.300000Z\tFKBW\t\t0.04998168904446332\t0.04998168904446332
                                    SHRI\t1970-01-01T00:00:02.900000Z\tSHRI\t\t0.007781200348629724\t0.007781200348629724
                                    """,
                            sink
                    );
                }
            }
            // not in
            try (RecordCursorFactory lookupFactory = select("select * from alcatel_traffic_tmp where deviceName not in ($1,$2) and time < '1970-01-01T00:00:00.300000Z'")) {
                bindVariableService.clear();
                bindVariableService.setStr(0, "FKBW");
                bindVariableService.setStr(1, "SHRI");
                try (RecordCursor cursor = lookupFactory.getCursor(sqlExecutionContext)) {
                    println(lookupFactory, cursor);
                    TestUtils.assertEquals(
                            """
                                    deviceName\ttime\tslot\tport\tdownStream\tupStream
                                    OQCN\t1970-01-01T00:00:00.000000Z\tOQCN\t\t0.004671510951376301\t0.004671510951376301
                                    MIWT\t1970-01-01T00:00:00.100000Z\tMIWT\t\t0.8736195736185558\t0.8736195736185558
                                    QUUG\t1970-01-01T00:00:00.200000Z\tQUUG\t\t0.6124307350390543\t0.6124307350390543
                                    """,
                            sink
                    );
                }
            }
        });
    }

    private void testBindVariableWithLike0(String keyword) throws Exception {
        assertMemoryLeak(() -> {
            execute("create table xy as (select rnd_str() v from long_sequence(100))");
            refreshTablesInBaseEngine();
            final ObjList<BindVarTuple> cases = new ObjList<>();
            cases.add(BindVarTuple.ok(
                    "MBE%",
                    """
                            v
                            MBEZGHW
                            """,
                    bindVariableService -> bindVariableService.setStr(0, "MBE%")
            ));
            cases.add(BindVarTuple.ok(
                    "Z%",
                    """
                            v
                            ZSQLDGLOG
                            ZLUOG
                            ZLCBDMIG
                            ZJYYFLSVI
                            ZWEVQTQO
                            ZSFXUNYQ
                            """,
                    bindVariableService -> bindVariableService.setStr(0, "Z%")
            ));
            cases.add(BindVarTuple.ok(
                    "Z% re-executed gives the same result",
                    """
                            v
                            ZSQLDGLOG
                            ZLUOG
                            ZLCBDMIG
                            ZJYYFLSVI
                            ZWEVQTQO
                            ZSFXUNYQ
                            """,
                    bindVariableService -> bindVariableService.setStr(0, "Z%")
            ));
            cases.add(BindVarTuple.ok(
                    "null matches nothing",
                    "v\n",
                    bindVariableService -> bindVariableService.setStr(0, null)
            ));
            assertQuery("xy where v " + keyword + " $1")
                    .noLeakCheck()
                    .assertBinds(cases);
        });
    }

    private void testFilterWithSymbolBindVariable(String query, boolean indexed) throws Exception {
        assertMemoryLeak(() -> {
            execute("create table x as " +
                    "(" +
                    "select" +
                    " rnd_double(0)*100 a," +
                    " rnd_symbol(5,4,4,1) b," +
                    " timestamp_sequence(0, 100000000000) k" +
                    " from" +
                    " long_sequence(20)" +
                    ")" + (indexed ? ", index(b) " : " ") + "timestamp(k) partition by DAY");

            assertQuery(query)
                    .noLeakCheck()
                    .timestamp("k")
                    .returns("""
                            a\tb\tk
                            97.71103146051203\tHYRX\t1970-01-07T22:40:00.000000Z
                            12.026122412833129\tHYRX\t1970-01-11T10:00:00.000000Z
                            """);
        });
    }

    private void testFilterWithSymbolBindVariableNotEquals(String query, boolean indexed) throws Exception {
        assertMemoryLeak(() -> {
            execute("create table x as " +
                    "(" +
                    "select" +
                    " rnd_double(0)*100 a," +
                    " rnd_symbol(5,4,4,1) b," +
                    " timestamp_sequence(0, 100000000000) k" +
                    " from" +
                    " long_sequence(5)" +
                    ")" + (indexed ? ", index(b) " : " ") + "timestamp(k) partition by DAY");

            assertQuery(query)
                    .noLeakCheck()
                    .timestamp("k")
                    .returns("""
                            a\tb\tk
                            11.427984775756228\t\t1970-01-01T00:00:00.000000Z
                            42.17768841969397\tVTJW\t1970-01-02T03:46:40.000000Z
                            23.90529010846525\tRXGZ\t1970-01-03T07:33:20.000000Z
                            70.94360487171201\tPEHN\t1970-01-04T11:20:00.000000Z
                            87.99634725391621\t\t1970-01-05T15:06:40.000000Z
                            """);
        });
    }

    private void testLatestByFilteredBySymbolIn(String ddl) throws Exception {
        assertMemoryLeak(() -> {
            execute(ddl);

            execute("insert into x values ('2021-11-17T17:35:01.000000Z', 'node1', 'cpu', 1)");
            execute("insert into x values ('2021-11-17T17:35:02.000000Z', 'node1', 'cpu', 10)");
            execute("insert into x values ('2021-11-17T17:35:03.000000Z', 'node1', 'cpu', 100)");
            execute("insert into x values ('2021-11-17T17:35:01.000000Z', 'node2', 'cpu', 7)");
            execute("insert into x values ('2021-11-17T17:35:02.000000Z', 'node2', 'cpu', 15)");
            execute("insert into x values ('2021-11-17T17:35:03.000000Z', 'node2', 'cpu', 75)");
            execute("insert into x values ('2021-11-17T17:35:01.000000Z', 'node3', 'cpu', 5)");
            execute("insert into x values ('2021-11-17T17:35:02.000000Z', 'node3', 'cpu', 20)");
            execute("insert into x values ('2021-11-17T17:35:03.000000Z', 'node3', 'cpu', 25)");
            execute("insert into x values ('2021-11-17T17:35:01.000000Z', 'node1', 'memory', 20)");
            execute("insert into x values ('2021-11-17T17:35:02.000000Z', 'node1', 'memory', 200)");
            execute("insert into x values ('2021-11-17T17:35:03.000000Z', 'node1', 'memory', 2000)");
            execute("insert into x values ('2021-11-17T17:35:01.000000Z', 'node2', 'memory', 30)");
            execute("insert into x values ('2021-11-17T17:35:02.000000Z', 'node2', 'memory', 300)");
            execute("insert into x values ('2021-11-17T17:35:03.000000Z', 'node2', 'memory', 3000)");
            execute("insert into x values ('2021-11-17T17:35:01.000000Z', 'node3', 'memory', 40)");
            execute("insert into x values ('2021-11-17T17:35:02.000000Z', 'node3', 'memory', 400)");
            execute("insert into x values ('2021-11-17T17:35:03.000000Z', 'node3', 'memory', 4000)");

            assertQuery("""
                    select metric, sum(value) from x\s
                    where node in ('node1', 'node2') and metric in ('cpu')\s
                    latest on ts partition by node""")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            metric\tsum
                            cpu\t175
                            """);
        });
    }

    private void testLatestByKeyValueWithBindVariable(String query, boolean indexed) throws Exception {
        assertMemoryLeak(() -> {
            execute("create table x as " +
                    "(" +
                    "select" +
                    " rnd_double(0)*100 a," +
                    " rnd_symbol(5,4,4,1) b," +
                    " timestamp_sequence(0, 100000000000) k" +
                    " from" +
                    " long_sequence(50)" +
                    ")" + (indexed ? ", index(b) " : " ") + "timestamp(k) partition by DAY");

            assertQuery(query)
                    .noLeakCheck()
                    .timestamp("k")
                    .returns("""
                            a\tb\tk
                            89.98921791869131\tHYRX\t1970-02-18T14:40:00.000000Z
                            """);
        });
    }

    private void testLatestByKeyValuesWithBindVariable(String query, boolean indexed) throws Exception {
        assertMemoryLeak(() -> {
            execute("create table x as " +
                    "(" +
                    "select" +
                    " rnd_double(0)*100 a," +
                    " rnd_symbol(5,4,4,1) b," +
                    " timestamp_sequence(0, 100000000000) k" +
                    " from" +
                    " long_sequence(50)" +
                    ")" + (indexed ? ", index(b) " : " ") + "timestamp(k) partition by DAY");

            assertQuery(query)
                    .noLeakCheck()
                    .timestamp("k")
                    .expectSize()
                    .returns("""
                            a\tb\tk
                            66.97969295620055\tVTJW\t1970-02-13T23:33:20.000000Z
                            89.98921791869131\tHYRX\t1970-02-18T14:40:00.000000Z
                            """);
        });
    }

    private void testLatestByMultiColumnPlusFilter(CharSequence ddl) throws Exception {
        assertMemoryLeak(() -> {
            execute(ddl);

            execute("insert into tab values ('d1', 'c1', 101.1, '2021-10-05T11:31:35.878Z')");
            execute("insert into tab values ('d1', 'c2', 102.1, '2021-10-05T11:31:35.878Z')");
            execute("insert into tab values ('d2', 'c1', 201.1, '2021-10-05T11:31:35.878Z')");
            execute("insert into tab values ('d1', 'c1', 101.2, '2021-10-05T12:31:35.878Z')");
            execute("insert into tab values ('d1', 'c2', 102.2, '2021-10-05T12:31:35.878Z')");
            execute("insert into tab values ('d2', 'c1', 201.2, '2021-10-05T12:31:35.878Z')");
            execute("insert into tab values ('d1', 'c1', 101.3, '2021-10-05T13:31:35.878Z')");
            execute("insert into tab values ('d1', 'c2', 102.3, '2021-10-05T13:31:35.878Z')");
            execute("insert into tab values ('d2', 'c1', 201.3, '2021-10-05T13:31:35.878Z')");
            execute("insert into tab values ('d1', 'c1', 101.4, '2021-10-05T14:31:35.878Z')");
            execute("insert into tab values ('d1', 'c2', 102.4, '2021-10-05T14:31:35.878Z')");
            execute("insert into tab values ('d2', 'c1', 201.4, '2021-10-05T14:31:35.878Z')");
            execute("insert into tab values ('d1', 'c2', 102.5, '2021-10-05T15:31:35.878Z')");
            execute("insert into tab values ('d2', 'c2', 401.1, '2021-10-06T11:31:35.878Z')");
            execute("insert into tab values ('d2', 'c1', 401.2, '2021-10-06T12:31:35.878Z')");
            execute("insert into tab values ('d2', 'c1', 111.7, '2021-10-06T15:31:35.878Z')");

            assertQuery("tab where id = 'd1' latest on ts partition by id, name")
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns("""
                            id\tname\tvalue\tts
                            d1\tc1\t101.4\t2021-10-05T14:31:35.878000Z
                            d1\tc2\t102.5\t2021-10-05T15:31:35.878000Z
                            """);
            assertQuery("tab where id != 'd2' and value < 102.5 latest on ts partition by id, name")
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns("""
                            id\tname\tvalue\tts
                            d1\tc1\t101.4\t2021-10-05T14:31:35.878000Z
                            d1\tc2\t102.4\t2021-10-05T14:31:35.878000Z
                            """);
            assertQuery("tab where name = 'c1' latest on ts partition by id, name")
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns("""
                            id\tname\tvalue\tts
                            d1\tc1\t101.4\t2021-10-05T14:31:35.878000Z
                            d2\tc1\t111.7\t2021-10-06T15:31:35.878000Z
                            """);
            assertQuery("tab where name != 'c2' and value <= 111.7 latest on ts partition by id, name")
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns("""
                            id\tname\tvalue\tts
                            d1\tc1\t101.4\t2021-10-05T14:31:35.878000Z
                            d2\tc1\t111.7\t2021-10-06T15:31:35.878000Z
                            """);
            assertQuery("tab where name = 'c2' latest on ts partition by id")
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns("""
                            id\tname\tvalue\tts
                            d1\tc2\t102.5\t2021-10-05T15:31:35.878000Z
                            d2\tc2\t401.1\t2021-10-06T11:31:35.878000Z
                            """);
            assertQuery("tab where id = 'd1' latest on ts partition by name")
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns("""
                            id\tname\tvalue\tts
                            d1\tc1\t101.4\t2021-10-05T14:31:35.878000Z
                            d1\tc2\t102.5\t2021-10-05T15:31:35.878000Z
                            """);
            assertQuery("tab where id = 'd2' latest on ts partition by name")
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns("""
                            id\tname\tvalue\tts
                            d2\tc2\t401.1\t2021-10-06T11:31:35.878000Z
                            d2\tc1\t111.7\t2021-10-06T15:31:35.878000Z
                            """);
            assertQuery("tab where id != 'd1' latest on ts partition by name")
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns("""
                            id\tname\tvalue\tts
                            d2\tc2\t401.1\t2021-10-06T11:31:35.878000Z
                            d2\tc1\t111.7\t2021-10-06T15:31:35.878000Z
                            """);
        });
    }

    private static void assertSerialProjectionBase(String sql) throws SqlException {
        try (RecordCursorFactory factory = select(sql)) {
            // UnionSymbolCastRecordCursorFactory is LEGACY's union projection; BATCH handles union symbol dictionaries natively.
            if (sqlExecutionContext.getQueryEngine() == QueryEngine.BATCH) {
                Assert.assertFalse(sql + " batch factory claims page frames", factory.supportsPageFrameCursor());
                return;
            }
            final UnionSymbolCastRecordCursorFactory projection = findUnionSymbolCastFactory(factory);
            Assert.assertNotNull(sql + " must build a symbol projection", projection);
            final RecordCursorFactory base = projection.getBaseFactory();
            Assert.assertNotNull(sql + " projection must expose its base", base);
            Assert.assertFalse(sql + " base claims page frames", base.supportsPageFrameCursor());
            Assert.assertFalse(sql + " base claims time frames", base.supportsTimeFrameCursor());
        }
    }

    private static void assertUnionKeyResolvesToRowText(String sql) throws SqlException {
        try (RecordCursorFactory factory = select(sql)) {
            Assert.assertEquals(sql + " must return SYMBOL", ColumnType.SYMBOL, factory.getMetadata().getColumnType(0));
            try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                final SymbolTable symbolTable = cursor.getSymbolTable(0);
                final Record record = cursor.getRecord();
                for (int row = 0; cursor.hasNext(); row++) {
                    // Read the key first: it is the accessor a key consumer would use, and reading
                    // the text first would hide a divergence behind the memoizer's own cache.
                    final int key = record.getInt(0);
                    TestUtils.assertEquals(sql + " row " + row + " key " + key, symbolTable.valueOf(key), record.getSymA(0));
                }
            }
        }
    }

    private static UnionSymbolCastRecordCursorFactory findUnionSymbolCastFactory(RecordCursorFactory factory) {
        for (RecordCursorFactory current = factory; current != null; current = current.getBaseFactory()) {
            if (current instanceof UnionSymbolCastRecordCursorFactory found) {
                return found;
            }
        }
        return null;
    }

    private static ObjList<CastStrToSymbolFunctionFactory.Func> findUnionSymbolCasts(RecordCursorFactory factory) {
        final ObjList<CastStrToSymbolFunctionFactory.Func> symbolCasts = new ObjList<>();
        for (RecordCursorFactory current = factory; current != null; current = current.getBaseFactory()) {
            final ObjList<Function> functions = projectionFunctions(current);
            if (functions != null) {
                for (int i = 0, n = functions.size(); i < n; i++) {
                    if (functions.getQuick(i) instanceof CastStrToSymbolFunctionFactory.Func symbolCast) {
                        symbolCasts.add(symbolCast);
                    }
                }
            }
            if (symbolCasts.size() > 0) {
                return symbolCasts;
            }
        }
        Assert.fail("could not find the union symbol casts in the factory chain");
        return null;
    }

    // Both projection factories expose their functions the same way, so the caller does not have
    // to know which one the compiler picked.
    private static ObjList<Function> projectionFunctions(RecordCursorFactory factory) {
        if (factory instanceof VirtualRecordCursorFactory virtualRecord) {
            return virtualRecord.getFunctions();
        }
        return factory instanceof UnionSymbolCastRecordCursorFactory projection ? projection.getFunctions() : null;
    }

    private void testLatestBySelectAllFilteredBySymbolIn(String ddl) throws Exception {
        assertMemoryLeak(() -> {
            execute(ddl);

            execute("insert into x values ('2021-11-17T17:35:01.000000Z', 'node1', 'cpu', 1)");
            execute("insert into x values ('2021-11-17T17:35:02.000000Z', 'node1', 'cpu', 10)");
            execute("insert into x values ('2021-11-17T17:35:03.000000Z', 'node1', 'cpu', 100)");
            execute("insert into x values ('2021-11-17T17:35:01.000000Z', 'node2', 'cpu', 7)");
            execute("insert into x values ('2021-11-17T17:35:02.000000Z', 'node2', 'cpu', 15)");
            execute("insert into x values ('2021-11-17T17:35:03.000000Z', 'node2', 'cpu', 75)");
            execute("insert into x values ('2021-11-17T17:35:01.000000Z', 'node3', 'cpu', 5)");
            execute("insert into x values ('2021-11-17T17:35:02.000000Z', 'node3', 'cpu', 20)");
            execute("insert into x values ('2021-11-17T17:35:03.000000Z', 'node3', 'cpu', 25)");
            execute("insert into x values ('2021-11-17T17:35:01.000000Z', 'node1', 'memory', 20)");
            execute("insert into x values ('2021-11-17T17:35:02.000000Z', 'node1', 'memory', 200)");
            execute("insert into x values ('2021-11-17T17:35:03.000000Z', 'node1', 'memory', 2000)");
            execute("insert into x values ('2021-11-17T17:35:01.000000Z', 'node2', 'memory', 30)");
            execute("insert into x values ('2021-11-17T17:35:02.000000Z', 'node2', 'memory', 300)");
            execute("insert into x values ('2021-11-17T17:35:03.000000Z', 'node2', 'memory', 3000)");
            execute("insert into x values ('2021-11-17T17:35:01.000000Z', 'node3', 'memory', 40)");
            execute("insert into x values ('2021-11-17T17:35:02.000000Z', 'node3', 'memory', 400)");
            execute("insert into x values ('2021-11-17T17:35:03.000000Z', 'node3', 'memory', 4000)");

            assertQuery("""
                    select * from x\s
                    where node in ('node2') and metric in ('cpu', 'memory')\s
                    latest on ts partition by node, metric""")
                    .noLeakCheck()
                    .timestamp("ts")
                    .expectSize()
                    .returns("""
                            ts\tnode\tmetric\tvalue
                            2021-11-17T17:35:03.000000Z\tnode2\tcpu\t75
                            2021-11-17T17:35:03.000000Z\tnode2\tmemory\t3000
                            """);
        });
    }

    private void testLatestBySupportedColumnTypes(CharSequence ddl) throws Exception {
        assertMemoryLeak(() -> {
            // supported: [BOOLEAN, CHAR, INT, LONG, LONG256, STRING, SYMBOL]
            execute(ddl);

            execute("insert into tab values (false, cast(24814 as short), 24814, 8260188555232587029, 0x7ee65ec7b6e3bc3a422a8855e9d7bfd29199af5c2aa91ba39c022fa261bdede7, 'J', 'ORANGE', '123', '1970-01-01T00:00:01.000000Z')");
            execute("insert into tab values (true, cast(14817 as short), 14817, 8260188555232587029, 0x4e1c798ce76392e690c6042566c5a1cda5b9a155686af43ac109ac68336ea0c9, 'A', 'COCO', 'XoXoX', '1970-01-01T00:00:02.000000Z')");
            execute("insert into tab values (true, cast(14817 as short), 14817, 3614738589890112276, 0x386129f34be87b5e3990fb6012dac1d3495a30aaa8bf53224e89d27e7ee5104e, 'Q', null, 'XoXoX', '1970-01-01T00:00:03.000000Z')");
            execute("insert into tab values (true, cast(24814 as short), 24814, 3614738589890112276, 0x7ee65ec7b6e3bc3a422a8855e9d7bfd29199af5c2aa91ba39c022fa261bdede7, 'J', null, 'XoXoX', '1970-01-01T00:00:04.000000Z')");
            execute("insert into tab values (true, cast(24814 as short), 24814, 8260188555232587029, 0x4e1c798ce76392e690c6042566c5a1cda5b9a155686af43ac109ac68336ea0c9, 'Q', 'BANANA', '_(*y*)_', '1970-01-01T00:00:05.000000Z')");
            execute("insert into tab values (false, cast(14817 as short), 14817, 6404066507400987550, 0x386129f34be87b5e3990fb6012dac1d3495a30aaa8bf53224e89d27e7ee5104e, 'M', null, '123', '1970-01-01T00:00:06.000000Z')");
            execute("insert into tab values (false, cast(14333 as short), 14333, 8260188555232587029, 0x7ee65ec7b6e3bc3a422a8855e9d7bfd29199af5c2aa91ba39c022fa261bdede7, 'J', 'COCO', '123', '1970-01-01T00:00:07.000000Z')");
            execute("insert into tab values (false, cast(14817 as short), 14817, 8260188555232587029, 0x4e1c798ce76392e690c6042566c5a1cda5b9a155686af43ac109ac68336ea0c9, 'Z', 'BANANA', '_(*y*)_', '1970-01-01T00:00:08.000000Z')");
            execute("insert into tab values (true, cast(24814 as short), 24814, 7759636733976435003, 0x386129f34be87b5e3990fb6012dac1d3495a30aaa8bf53224e89d27e7ee5104e, 'J', 'ORANGE', '123', '1970-01-01T00:00:09.000000Z')");
            execute("insert into tab values (false, cast(24814 as short), 24814, 6404066507400987550, 0x8b04de5aad1f110fdda84f010e21add4b83e6733ca158dd091627fc790e28086, 'W', 'BANANA', '123', '1970-01-01T00:00:10.000000Z')");
            execute("insert into tab values (false, cast(24814 as short), 24814, 6404066507400987550, 0x8b04de5aad1f110fdda84f010e21add4b83e6733ca158dd091627fc790e28086, 'W', 'BANANA', '123', '1970-01-02T00:00:01.000000Z')");
            expectSqlResult(
                    """
                            boolean\tshort\tint\tlong\tlong256\tchar\tstring\tsymbol\tts
                            true\t24814\t24814\t7759636733976435003\t0x386129f34be87b5e3990fb6012dac1d3495a30aaa8bf53224e89d27e7ee5104e\tJ\tORANGE\t123\t1970-01-01T00:00:09.000000Z
                            false\t24814\t24814\t6404066507400987550\t0x8b04de5aad1f110fdda84f010e21add4b83e6733ca158dd091627fc790e28086\tW\tBANANA\t123\t1970-01-02T00:00:01.000000Z
                            """,
                    "tab latest on ts partition by boolean"
            );

            expectSqlResult(
                    """
                            boolean\tshort\tint\tlong\tlong256\tchar\tstring\tsymbol\tts
                            false\t14333\t14333\t8260188555232587029\t0x7ee65ec7b6e3bc3a422a8855e9d7bfd29199af5c2aa91ba39c022fa261bdede7\tJ\tCOCO\t123\t1970-01-01T00:00:07.000000Z
                            false\t14817\t14817\t8260188555232587029\t0x4e1c798ce76392e690c6042566c5a1cda5b9a155686af43ac109ac68336ea0c9\tZ\tBANANA\t_(*y*)_\t1970-01-01T00:00:08.000000Z
                            false\t24814\t24814\t6404066507400987550\t0x8b04de5aad1f110fdda84f010e21add4b83e6733ca158dd091627fc790e28086\tW\tBANANA\t123\t1970-01-02T00:00:01.000000Z
                            """,
                    "tab latest on ts partition by short"
            );

            expectSqlResult(
                    """
                            boolean\tshort\tint\tlong\tlong256\tchar\tstring\tsymbol\tts
                            false\t14333\t14333\t8260188555232587029\t0x7ee65ec7b6e3bc3a422a8855e9d7bfd29199af5c2aa91ba39c022fa261bdede7\tJ\tCOCO\t123\t1970-01-01T00:00:07.000000Z
                            false\t14817\t14817\t8260188555232587029\t0x4e1c798ce76392e690c6042566c5a1cda5b9a155686af43ac109ac68336ea0c9\tZ\tBANANA\t_(*y*)_\t1970-01-01T00:00:08.000000Z
                            false\t24814\t24814\t6404066507400987550\t0x8b04de5aad1f110fdda84f010e21add4b83e6733ca158dd091627fc790e28086\tW\tBANANA\t123\t1970-01-02T00:00:01.000000Z
                            """,
                    "tab latest on ts partition by int"
            );

            expectSqlResult(
                    """
                            boolean\tshort\tint\tlong\tlong256\tchar\tstring\tsymbol\tts
                            true\t24814\t24814\t3614738589890112276\t0x7ee65ec7b6e3bc3a422a8855e9d7bfd29199af5c2aa91ba39c022fa261bdede7\tJ\t\tXoXoX\t1970-01-01T00:00:04.000000Z
                            false\t14817\t14817\t8260188555232587029\t0x4e1c798ce76392e690c6042566c5a1cda5b9a155686af43ac109ac68336ea0c9\tZ\tBANANA\t_(*y*)_\t1970-01-01T00:00:08.000000Z
                            true\t24814\t24814\t7759636733976435003\t0x386129f34be87b5e3990fb6012dac1d3495a30aaa8bf53224e89d27e7ee5104e\tJ\tORANGE\t123\t1970-01-01T00:00:09.000000Z
                            false\t24814\t24814\t6404066507400987550\t0x8b04de5aad1f110fdda84f010e21add4b83e6733ca158dd091627fc790e28086\tW\tBANANA\t123\t1970-01-02T00:00:01.000000Z
                            """,
                    "tab latest on ts partition by long"
            );

            expectSqlResult(
                    """
                            boolean\tshort\tint\tlong\tlong256\tchar\tstring\tsymbol\tts
                            false\t14333\t14333\t8260188555232587029\t0x7ee65ec7b6e3bc3a422a8855e9d7bfd29199af5c2aa91ba39c022fa261bdede7\tJ\tCOCO\t123\t1970-01-01T00:00:07.000000Z
                            false\t14817\t14817\t8260188555232587029\t0x4e1c798ce76392e690c6042566c5a1cda5b9a155686af43ac109ac68336ea0c9\tZ\tBANANA\t_(*y*)_\t1970-01-01T00:00:08.000000Z
                            true\t24814\t24814\t7759636733976435003\t0x386129f34be87b5e3990fb6012dac1d3495a30aaa8bf53224e89d27e7ee5104e\tJ\tORANGE\t123\t1970-01-01T00:00:09.000000Z
                            false\t24814\t24814\t6404066507400987550\t0x8b04de5aad1f110fdda84f010e21add4b83e6733ca158dd091627fc790e28086\tW\tBANANA\t123\t1970-01-02T00:00:01.000000Z
                            """,
                    "tab latest on ts partition by long256"
            );

            expectSqlResult(
                    """
                            boolean\tshort\tint\tlong\tlong256\tchar\tstring\tsymbol\tts
                            true\t14817\t14817\t8260188555232587029\t0x4e1c798ce76392e690c6042566c5a1cda5b9a155686af43ac109ac68336ea0c9\tA\tCOCO\tXoXoX\t1970-01-01T00:00:02.000000Z
                            true\t24814\t24814\t8260188555232587029\t0x4e1c798ce76392e690c6042566c5a1cda5b9a155686af43ac109ac68336ea0c9\tQ\tBANANA\t_(*y*)_\t1970-01-01T00:00:05.000000Z
                            false\t14817\t14817\t6404066507400987550\t0x386129f34be87b5e3990fb6012dac1d3495a30aaa8bf53224e89d27e7ee5104e\tM\t\t123\t1970-01-01T00:00:06.000000Z
                            false\t14817\t14817\t8260188555232587029\t0x4e1c798ce76392e690c6042566c5a1cda5b9a155686af43ac109ac68336ea0c9\tZ\tBANANA\t_(*y*)_\t1970-01-01T00:00:08.000000Z
                            true\t24814\t24814\t7759636733976435003\t0x386129f34be87b5e3990fb6012dac1d3495a30aaa8bf53224e89d27e7ee5104e\tJ\tORANGE\t123\t1970-01-01T00:00:09.000000Z
                            false\t24814\t24814\t6404066507400987550\t0x8b04de5aad1f110fdda84f010e21add4b83e6733ca158dd091627fc790e28086\tW\tBANANA\t123\t1970-01-02T00:00:01.000000Z
                            """,
                    "tab latest on ts partition by char"
            );

            expectSqlResult(
                    """
                            boolean\tshort\tint\tlong\tlong256\tchar\tstring\tsymbol\tts
                            false\t14817\t14817\t6404066507400987550\t0x386129f34be87b5e3990fb6012dac1d3495a30aaa8bf53224e89d27e7ee5104e\tM\t\t123\t1970-01-01T00:00:06.000000Z
                            false\t14333\t14333\t8260188555232587029\t0x7ee65ec7b6e3bc3a422a8855e9d7bfd29199af5c2aa91ba39c022fa261bdede7\tJ\tCOCO\t123\t1970-01-01T00:00:07.000000Z
                            true\t24814\t24814\t7759636733976435003\t0x386129f34be87b5e3990fb6012dac1d3495a30aaa8bf53224e89d27e7ee5104e\tJ\tORANGE\t123\t1970-01-01T00:00:09.000000Z
                            false\t24814\t24814\t6404066507400987550\t0x8b04de5aad1f110fdda84f010e21add4b83e6733ca158dd091627fc790e28086\tW\tBANANA\t123\t1970-01-02T00:00:01.000000Z
                            """,
                    "tab latest on ts partition by string"
            );

            expectSqlResult(
                    """
                            boolean\tshort\tint\tlong\tlong256\tchar\tstring\tsymbol\tts
                            true\t24814\t24814\t3614738589890112276\t0x7ee65ec7b6e3bc3a422a8855e9d7bfd29199af5c2aa91ba39c022fa261bdede7\tJ\t\tXoXoX\t1970-01-01T00:00:04.000000Z
                            false\t14817\t14817\t8260188555232587029\t0x4e1c798ce76392e690c6042566c5a1cda5b9a155686af43ac109ac68336ea0c9\tZ\tBANANA\t_(*y*)_\t1970-01-01T00:00:08.000000Z
                            false\t24814\t24814\t6404066507400987550\t0x8b04de5aad1f110fdda84f010e21add4b83e6733ca158dd091627fc790e28086\tW\tBANANA\t123\t1970-01-02T00:00:01.000000Z
                            """,
                    "tab latest on ts partition by symbol"
            );
        });
    }
}
