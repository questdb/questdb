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

package io.questdb.test.griffin.engine.functions.bool;

import io.questdb.cairo.AbstractRecordCursorFactory;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.GenericRecordMetadata;
import io.questdb.cairo.IndexType;
import io.questdb.cairo.TableColumnMetadata;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.TextPlanSink;
import io.questdb.griffin.engine.functions.CursorFunction;
import io.questdb.griffin.engine.functions.SymbolFunction;
import io.questdb.griffin.engine.functions.bool.InSymbolCursorFunctionFactory;
import io.questdb.griffin.engine.functions.constants.BooleanConstant;
import io.questdb.griffin.engine.functions.constants.NullConstant;
import io.questdb.griffin.engine.functions.constants.SymbolConstant;
import io.questdb.std.CharSequenceHashSet;
import io.questdb.std.Chars;
import io.questdb.std.IntList;
import io.questdb.std.ObjList;
import io.questdb.std.str.Utf8Sequence;
import io.questdb.std.str.Utf8String;
import io.questdb.std.str.Utf8StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

public class InSymbolCursorFunctionFactoryTest extends AbstractCairoTest {

    @Test
    public void testBindVariableInCursor() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (s STRING, sym SYMBOL)");
            execute("INSERT INTO t VALUES ('abc', 'abc'), ('xyz', 'xyz')");
            assertBindVariableInCursor("SELECT $1 IN (SELECT sym FROM t) r", "r\ntrue\n", "r\nfalse\n", "r\nfalse\n");
            assertBindVariableInCursor("SELECT $1 IN ((SELECT s FROM t LIMIT 1)) r", "r\ntrue\n", "r\nfalse\n", "r\nfalse\n");
            assertBindVariableInCursor("SELECT $1 IN (SELECT null) r", "r\nfalse\n", "r\nfalse\n", "r\ntrue\n");
        });
    }

    @Test
    public void testCursorCloneOwnsImmutableState() throws Exception {
        assertMemoryLeak(() -> {
            TestCursorFactory donorRhs = new TestCursorFactory(ColumnType.SYMBOL);
            TestCursorFactory cloneRhs = new TestCursorFactory(ColumnType.SYMBOL);
            donorRhs.values.add(null);
            donorRhs.values.add("old");
            try (Function clone = newInFunction(cloneRhs)) {
                try (Function donor = newInFunction(donorRhs)) {
                    donor.init(null, sqlExecutionContext);
                    donor.offerStateTo(clone);
                    clone.init(null, sqlExecutionContext);
                    Assert.assertEquals(0, cloneRhs.openCount);
                    Assert.assertEquals(1, cloneRhs.initCount);
                    Assert.assertNotSame(valueSet(donor), valueSet(clone));
                    Assert.assertSame(key(valueSet(donor), "old"), key(valueSet(clone), "old"));
                    donorRhs.values.clear();
                    donorRhs.values.add("new");
                    donor.init(null, sqlExecutionContext);
                    Assert.assertTrue(matches(clone, "old"));
                    Assert.assertTrue(matches(clone, null));
                    Assert.assertFalse(matches(clone, "new"));
                    donor.offerStateTo(clone);
                    clone.init(null, sqlExecutionContext);
                    Assert.assertEquals(0, cloneRhs.openCount);
                    Assert.assertEquals(2, cloneRhs.initCount);
                    Assert.assertFalse(matches(clone, "old"));
                    Assert.assertFalse(matches(clone, null));
                }
                Assert.assertTrue(matches(clone, "new"));
            }
        });
    }

    @Test
    public void testCursorInitFailureClearsPreviousAndRetries() throws Exception {
        assertMemoryLeak(() -> {
            for (int failure = 1; failure <= 4; failure++) {
                TestCursorFactory rhs = new TestCursorFactory(ColumnType.STRING);
                rhs.values.add("old");
                try (Function function = newInFunction(rhs)) {
                    function.init(null, sqlExecutionContext);
                    rhs.values.clear();
                    rhs.values.add("partial");
                    rhs.values.add("other");
                    rhs.failure = failure;
                    try {
                        function.init(null, sqlExecutionContext);
                        Assert.fail("expected failure " + failure);
                    } catch (IllegalStateException e) {
                        Assert.assertEquals("failure " + failure, e.getMessage());
                    }
                    Assert.assertEquals(failure <= 2 ? 1 : 2, rhs.closeCount);
                    Assert.assertFalse(matches(function, "old"));
                    rhs.failure = 0;
                    rhs.values.clear();
                    rhs.values.add("retry");
                    function.init(null, sqlExecutionContext);
                    Assert.assertTrue(matches(function, "retry"));
                    Assert.assertFalse(matches(function, "old"));
                    Assert.assertFalse(matches(function, "partial"));
                    Assert.assertEquals(1, valueSet(function).size());
                }
            }
        });
    }

    @Test
    public void testCursorCopiesEachDistinctValueOncePerRun() throws Exception {
        assertMemoryLeak(() -> {
            for (int type : new int[]{ColumnType.SYMBOL, ColumnType.STRING, ColumnType.VARCHAR}) {
                TestCursorFactory rhs = new TestCursorFactory(type);
                rhs.values.add(null);
                rhs.values.add("");
                rhs.values.add("alpha");
                rhs.values.add("é🌍");
                rhs.values.add("Aa");
                rhs.values.add("BB");
                rhs.values.add("alpha");
                try (Function function = newInFunction(rhs)) {
                    function.init(null, sqlExecutionContext);
                    // NULL and the repeated "alpha" take no copy
                    final int expectedCopiesPerRun = type == ColumnType.VARCHAR ? 0 : 5;
                    Assert.assertEquals(expectedCopiesPerRun, rhs.flyweight.copyCount);
                    rhs.values.setQuick(2, "BB");
                    rhs.values.setQuick(5, "alpha");
                    for (int i = 0; i < 3; i++) {
                        function.init(null, sqlExecutionContext);
                        Assert.assertEquals(expectedCopiesPerRun * (i + 2), rhs.flyweight.copyCount);
                        Assert.assertEquals(6, valueSet(function).size());
                        Assert.assertTrue(matches(function, null));
                        for (String value : new String[]{"", "alpha", "é🌍", "Aa", "BB"}) {
                            Assert.assertTrue(key(valueSet(function), value) instanceof String);
                            Assert.assertTrue(matches(function, value));
                        }
                        Assert.assertFalse(matches(function, "aa"));
                        Assert.assertFalse(matches(function, "é"));
                    }
                    rhs.values.clear();
                    rhs.values.add("alpha");
                    rhs.values.add("new");
                    function.init(null, sqlExecutionContext);
                    Assert.assertEquals(2, valueSet(function).size());
                    Assert.assertTrue(matches(function, "alpha"));
                    Assert.assertTrue(matches(function, "new"));
                    Assert.assertFalse(matches(function, null));
                    Assert.assertFalse(matches(function, "BB"));
                    rhs.values.clear();
                    function.init(null, sqlExecutionContext);
                    Assert.assertEquals(0, valueSet(function).size());
                    Assert.assertFalse(matches(function, "alpha"));
                    Assert.assertFalse(matches(function, null));
                }
            }
        });
    }

    @Test
    public void testCursorRetainsOnlyCurrentStringsAfterLongValueRotation() throws Exception {
        assertMemoryLeak(() -> {
            TestCursorFactory rhs = new TestCursorFactory(ColumnType.SYMBOL);
            String longValue = "x".repeat(65_536);
            try (Function function = newInFunction(rhs)) {
                for (int position = 0; position < 16; position++) {
                    rhs.values.clear();
                    for (int i = 0; i < 16; i++) {
                        rhs.values.add(i == position ? longValue : "s" + i);
                    }
                    function.init(null, sqlExecutionContext);
                    Assert.assertEquals(longValue, key(valueSet(function), longValue));
                    Assert.assertEquals(16, valueSet(function).size());
                    for (int i = 0; i < 16; i++) {
                        Assert.assertTrue(matches(function, rhs.values.getQuick(i)));
                    }
                }
                rhs.values.clear();
                rhs.values.add("small");
                function.init(null, sqlExecutionContext);
                Assert.assertEquals(1, valueSet(function).size());
                Assert.assertEquals("small", valueSet(function).get(0));
                Assert.assertFalse(matches(function, longValue));
            }
        });
    }

    @Test
    public void testNullBeforeCursorSetGrowth() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE lhs (v STRING)");
            execute("INSERT INTO lhs VALUES (NULL), ('s1'), ('s16'), (''), ('é🌍'), ('absent')");
            execute("CREATE TABLE rhs (s SYMBOL CACHE)");
            execute("INSERT INTO rhs VALUES (NULL)");
            execute("INSERT INTO rhs SELECT 's' || x::STRING FROM long_sequence(16)");
            execute("INSERT INTO rhs VALUES (''), ('é🌍'), ('s1'), (NULL)");
            for (int type : new int[]{ColumnType.SYMBOL, ColumnType.STRING, ColumnType.VARCHAR}) {
                String projection = "s::" + ColumnType.nameOf(type);
                assertQuery("SELECT v::SYMBOL IN (SELECT " + projection + " FROM rhs) AS matched FROM lhs")
                        .noLeakCheck()
                        .expectSize()
                        .returns("matched\ntrue\ntrue\ntrue\ntrue\ntrue\nfalse\n");
            }
            assertQuery("SELECT v::SYMBOL IN (SELECT s FROM rhs GROUP BY s) AS matched FROM lhs")
                    .noLeakCheck()
                    .expectSize()
                    .withPlanContaining("GroupBy vectorized: true")
                    .withBatchPlanContaining("Group By", "Subquery #1")
                    .returns("matched\ntrue\ntrue\ntrue\ntrue\ntrue\nfalse\n");
        });
    }

    @Test
    public void testMalformedVarcharInSymbolCursorMatchesNullNotPrefix() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE x (v VARCHAR)");
            execute("CREATE TABLE y (str STRING, sym SYMBOL)");
            execute("""
                    INSERT INTO y VALUES
                        ('abc', 'abc'),
                        (NULL, NULL)
                    """);
            try (TableWriter writer = getWriter("x")) {
                TableWriter.Row row = writer.newRow();
                row.putVarchar(0, new Utf8String(new byte[]{'a', 'b', 'c', (byte) 0xC3}, false));
                row.append();
                writer.commit();
            }

            assertQuery("SELECT cast(str AS symbol) IN (SELECT v FROM x) matched FROM y")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            matched
                            false
                            true
                            """);
            assertQuery("SELECT sym IN (SELECT v FROM x) matched FROM y")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            matched
                            false
                            true
                            """);
        });
    }

    @Test
    public void testNullCursorCloneTakesItsDonorsAnswer() throws Exception {
        // a worker's clone takes whether the sub-query returned a row from the function that read it, and keeps that
        // answer until the next offer; a function of another kind takes nothing
        assertMemoryLeak(() -> {
            final TestCursorFactory donorRhs = new TestCursorFactory(ColumnType.NULL);
            final TestCursorFactory cloneRhs = new TestCursorFactory(ColumnType.NULL);
            donorRhs.values.add(null);
            try (
                    Function clone = newInFunction(cloneRhs);
                    Function donor = newInFunction(donorRhs);
                    Function other = newInFunction(new TestCursorFactory(ColumnType.SYMBOL))
            ) {
                donor.init(null, sqlExecutionContext);
                donor.offerStateTo(other);
                Assert.assertFalse(Chars.contains(plan(donor), "[state-shared]"));
                donor.offerStateTo(clone);
                TestUtils.assertContains(plan(donor), "[state-shared]");
                clone.init(null, sqlExecutionContext);
                Assert.assertEquals(0, cloneRhs.openCount);
                Assert.assertEquals(1, cloneRhs.initCount);
                Assert.assertTrue(matches(clone, null));
                Assert.assertFalse(matches(clone, "a"));
                Assert.assertFalse(Chars.contains(plan(clone), "[state-shared]"));
                donorRhs.values.clear();
                donor.init(null, sqlExecutionContext);
                Assert.assertFalse(Chars.contains(plan(donor), "[state-shared]"));
                Assert.assertFalse(matches(donor, null));
                Assert.assertTrue(matches(clone, null));
                donor.offerStateTo(clone);
                clone.init(null, sqlExecutionContext);
                Assert.assertEquals(0, cloneRhs.openCount);
                Assert.assertFalse(matches(clone, null));
            }
        });
    }

    @Test
    public void testNullCursorFunctionIsAsConstantAsItsArguments() throws Exception {
        // a sub-query of a NULL column matches the NULL value once it returns a row, which the function reads as it
        // initializes; it holds the sub-query, which it closes, and is as constant as both arguments, as the factory
        // declares: neither beside a sub-query, and as constant as the value beside a NULL constant
        assertMemoryLeak(() -> {
            bindVariableService.clear();
            bindVariableService.setStr(0, "a");
            final Function[] values = {new SymbolConstant("a", 0), NullConstant.NULL, bindVariableService.getFunction(0)};
            for (Function value : values) {
                final TestCursorFactory rhs = new TestCursorFactory(ColumnType.NULL);
                final ObjList<Function> args = new ObjList<>();
                args.add(value);
                args.add(new CursorFunction(rhs));
                final Function function = new InSymbolCursorFunctionFactory().newInstance(0, args, new IntList(), configuration, sqlExecutionContext);
                try {
                    Assert.assertFalse(function.isConstant());
                    Assert.assertFalse(function.isRuntimeConstant());
                    function.init(null, sqlExecutionContext);
                    Assert.assertFalse(function.getBool(null));
                    rhs.values.add(null);
                    function.init(null, sqlExecutionContext);
                    Assert.assertEquals(value.isNullConstant(), function.getBool(null));
                    Assert.assertEquals(0, rhs.closeFactoryCount);
                } finally {
                    function.close();
                }
                Assert.assertEquals(1, rhs.closeFactoryCount);
                Assert.assertEquals(2, rhs.openCount);
                Assert.assertEquals(2, rhs.closeCount);
            }
            for (Function value : values) {
                final ObjList<Function> args = new ObjList<>();
                args.add(value);
                args.add(NullConstant.NULL);
                final Function function = new InSymbolCursorFunctionFactory().newInstance(0, args, new IntList(), configuration, sqlExecutionContext);
                Assert.assertEquals(value.isConstant(), function.isConstant());
                Assert.assertEquals(value.isRuntimeConstant(), function.isRuntimeConstant());
                Assert.assertEquals(value.isNullConstant(), function.getBool(null));
                function.init(null, sqlExecutionContext);
                Assert.assertEquals(value.isNullConstant(), function.getBool(null));
                if (value.isNullConstant()) {
                    Assert.assertSame(BooleanConstant.TRUE, function);
                }
            }
        });
    }

    @Test
    public void testNullInCursorInFilter() throws Exception {
        assertQuery("SELECT x FROM long_sequence(3) WHERE NULL IN (SELECT 'abc'::symbol);")
                .ddl(null)
                .returns("x\n");
    }

    @Test
    public void testNullInCursorInSelect() throws Exception {
        assertQuery("SELECT NULL IN (SELECT 'abc'::symbol);")
                .ddl(null)
                .expectSize()
                .returns("""
                        column
                        false
                        """);
    }

    @Test
    public void testNullInNullCursorInFilter() throws Exception {
        assertQuery("SELECT x FROM long_sequence(3) WHERE NULL IN (SELECT 'abc'::symbol);")
                .ddl(null)
                .returns("x\n");
    }

    @Test
    public void testNullInNullCursorInSelect() throws Exception {
        assertQuery("SELECT NULL IN (SELECT NULL);")
                .ddl(null)
                .expectSize()
                .returns("""
                        column
                        true
                        """);
    }

    @Test
    public void testNullInNullInFilter() throws Exception {
        assertQuery("SELECT x FROM long_sequence(3) WHERE NULL IN NULL;")
                .ddl(null)
                .expectSize()
                .returns("""
                        x
                        1
                        2
                        3
                        """);
    }

    @Test
    public void testNullInNullInSelect() throws Exception {
        assertQuery("SELECT NULL IN NULL;")
                .ddl(null)
                .expectSize()
                .returns("""
                        column
                        true
                        """);
    }

    @Test
    public void testSymbolColumnInCursorInFilter() throws Exception {
        assertQuery("select * from x where b in (select 'RXGZ'::symbol from long_sequence(3))")
                .ddl("create table x as (" +
                        "select" +
                        " rnd_double(0)*100 a," +
                        " rnd_symbol(5,4,4,1) b," +
                        " timestamp_sequence(0, 100000000000) k" +
                        " from long_sequence(5)" +
                        ") timestamp(k) partition by DAY")
                .timestamp("k")
                .returns("""
                        a\tb\tk
                        23.90529010846525\tRXGZ\t1970-01-03T07:33:20.000000Z
                        """);
    }

    @Test
    public void testSymbolColumnInCursorInSelect() throws Exception {
        assertQuery("select b in (select 'RXGZ'::symbol from long_sequence(3)), b from x")
                .ddl("create table x as (" +
                        "select" +
                        " rnd_double(0)*100 a," +
                        " rnd_symbol(5,4,4,1) b," +
                        " timestamp_sequence(0, 100000000000) k" +
                        " from long_sequence(5)" +
                        ") timestamp(k) partition by DAY")
                .expectSize()
                .returns("""
                        column\tb
                        false\t
                        false\tVTJW
                        true\tRXGZ
                        false\tPEHN
                        false\t
                        """);
    }

    @Test
    public void testSymbolColumnInNullInFilter() throws Exception {
        assertQuery("select * from x where b in (select null from long_sequence(10))")
                .ddl("create table x as (" +
                        "select" +
                        " rnd_double(0)*100 a," +
                        " rnd_symbol(5,4,4,1) b," +
                        " timestamp_sequence(0, 100000000000) k" +
                        " from long_sequence(5)" +
                        ") timestamp(k) partition by DAY")
                .timestamp("k")
                .returns("""
                        a\tb\tk
                        11.427984775756228\t\t1970-01-01T00:00:00.000000Z
                        87.99634725391621\t\t1970-01-05T15:06:40.000000Z
                        """);
    }

    @Test
    public void testStringAndVarcharColumnInSymbolCursorInSelect() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (s STRING, v VARCHAR, sym SYMBOL)");
            execute("INSERT INTO t VALUES ('a', 'a', 'a'), ('b', 'x', 'b'), (NULL, NULL, 'c'), ('z', 'b', NULL)");
            // Non-WHERE STRING / VARCHAR LHS resolve to InStrFunctionFactory / InVarcharFunctionFactory,
            // not InSymbolCursorFunctionFactory, and reject a cursor argument with the same error and
            // position on both engines.
            assertQuery("SELECT s IN (SELECT sym FROM t) FROM t")
                    .noLeakCheck()
                    .fails(13, "constant expected");
            assertQuery("SELECT v IN (SELECT sym FROM t) FROM t")
                    .noLeakCheck()
                    .fails(13, "constant expected");
            // Casting STRING / VARCHAR LHS to SYMBOL binds InSymbolCursorFunctionFactory on both engines.
            assertQuery("SELECT s::SYMBOL IN (SELECT sym FROM t WHERE sym IS NOT NULL) s_in, v::SYMBOL IN (SELECT sym FROM t WHERE sym IS NOT NULL) v_in FROM t")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            s_in\tv_in
                            true\ttrue
                            true\tfalse
                            false\tfalse
                            false\ttrue
                            """);
            assertQuery("SELECT s::SYMBOL IN (SELECT sym FROM t) s_in, v::SYMBOL IN (SELECT sym FROM t) v_in FROM t")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            s_in\tv_in
                            true\ttrue
                            true\tfalse
                            true\ttrue
                            false\ttrue
                            """);
        });
    }

    @Test
    public void testSymbolColumnInNullInSelect() throws Exception {
        assertQuery("select b in (select null from long_sequence(10)), b from x")
                .ddl("create table x as (" +
                        "select" +
                        " rnd_double(0)*100 a," +
                        " rnd_symbol(5,4,4,1) b," +
                        " timestamp_sequence(0, 100000000000) k" +
                        " from long_sequence(5)" +
                        ") timestamp(k) partition by DAY")
                .expectSize()
                .returns("""
                        column\tb
                        true\t
                        false\tVTJW
                        false\tRXGZ
                        false\tPEHN
                        true\t
                        """);
    }

    @Test
    public void testSymbolExprInNullInFilter() throws Exception {
        assertQuery("select * from x where substring(b, 1, 2)::symbol in (select null from long_sequence(10))")
                .ddl("create table x as (" +
                        "select" +
                        " rnd_double(0)*100 a," +
                        " rnd_symbol(5,4,4,1) b," +
                        " timestamp_sequence(0, 100000000000) k" +
                        " from long_sequence(5)" +
                        ") timestamp(k) partition by DAY")
                .timestamp("k")
                .returns("""
                        a\tb\tk
                        11.427984775756228\t\t1970-01-01T00:00:00.000000Z
                        87.99634725391621\t\t1970-01-05T15:06:40.000000Z
                        """);
    }

    @Test
    public void testSymbolExprInNullInSelect() throws Exception {
        assertQuery("select substring(b, 1, 2)::symbol in (select null from long_sequence(10)), b from x")
                .ddl("create table x as (" +
                        "select" +
                        " rnd_double(0)*100 a," +
                        " rnd_symbol(5,4,4,1) b," +
                        " timestamp_sequence(0, 100000000000) k" +
                        " from long_sequence(5)" +
                        ") timestamp(k) partition by DAY")
                .expectSize()
                .returns("""
                        column\tb
                        true\t
                        false\tVTJW
                        false\tRXGZ
                        false\tPEHN
                        true\t
                        """);
    }

    @Test
    public void testSymbolInCursorInFilter() throws Exception {
        assertQuery("SELECT x FROM long_sequence(3) WHERE 'abc'::symbol IN (SELECT 'abc'::symbol);")
                .ddl(null)
                .returns("""
                        x
                        1
                        2
                        3
                        """);
    }

    @Test
    public void testSymbolInCursorInSelect() throws Exception {
        assertQuery("SELECT 'abc'::symbol IN (SELECT 'abc'::symbol);")
                .ddl(null)
                .expectSize()
                .returns("""
                        column
                        true
                        """);
    }

    @Test
    public void testSymbolInNullCursorInFilter() throws Exception {
        assertQuery("SELECT x FROM long_sequence(3) WHERE 'foobar'::symbol IN (SELECT NULL);")
                .ddl(null)
                .returns("x\n");
    }

    @Test
    public void testSymbolInNullCursorInSelect() throws Exception {
        assertQuery("SELECT 'foobar'::symbol IN (SELECT NULL);")
                .ddl(null)
                .expectSize()
                .returns("""
                        column
                        false
                        """);
    }

    @Test
    public void testSymbolInNullInFilter() throws Exception {
        assertQuery("SELECT x FROM long_sequence(3) WHERE 'foobar'::symbol IN NULL;")
                .ddl(null)
                .returns("x\n");
    }

    @Test
    public void testSymbolInNullInSelect() throws Exception {
        assertQuery("SELECT 'foobar'::symbol IN NULL;")
                .ddl(null)
                .expectSize()
                .returns("""
                        column
                        false
                        """);
    }

    @Test
    public void testSymbolInSymbolInFilter() throws Exception {
        assertQuery("SELECT x FROM long_sequence(3) WHERE 'foobar'::symbol IN 'foobar'::symbol;")
                .ddl(null)
                .expectSize()
                .returns("""
                        x
                        1
                        2
                        3
                        """);
    }

    @Test
    public void testSymbolInSymbolInSelect() throws Exception {
        assertQuery("SELECT 'foo'::symbol IN 'bar'::symbol;")
                .ddl(null)
                .expectSize()
                .returns("""
                        column
                        false
                        """);
    }

    @Test
    public void testSubqueryColumnOfAnotherTypeFailsAtTheColumn() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, isym SYMBOL INDEX, sym SYMBOL, px DOUBLE) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE chars (c CHAR)");
            // the sub-query, the token of its first column, and the type of that column
            final String[][] subqueries = {
                    {"SELECT 'A'", "'A'", "CHAR"},
                    {"SELECT 'A' c UNION ALL SELECT 'B'", "'A'", "CHAR"},
                    {"SELECT c FROM chars", "c FROM", "CHAR"},
                    {"SELECT 1", "1", "INT"},
                    {"SELECT x FROM long_sequence(1)", "x FROM", "LONG"},
                    {"SELECT true", "true", "BOOLEAN"},
                    {"SELECT px > 0 FROM t", "> 0", "BOOLEAN"},
            };
            final String[] queries = {
                    "SELECT ts FROM t WHERE {col} IN ({sub})",
                    "SELECT ts FROM t WHERE {col} NOT IN ({sub})",
                    "SELECT ts FROM t WHERE px > 0 AND {col} IN ({sub})",
                    "SELECT ts FROM t WHERE px > 0 OR {col} IN ({sub})",
                    "SELECT ts FROM t WHERE {col} IN ({sub}) LATEST ON ts PARTITION BY {col}",
                    "SELECT ts, {col} IN ({sub}) FROM t",
            };
            for (String col : new String[]{"isym", "sym"}) {
                for (String query : queries) {
                    for (String[] subquery : subqueries) {
                        final String sql = query.replace("{col}", col).replace("{sub}", subquery[0]);
                        assertFailsAt(sql, sql.indexOf(subquery[0]) + subquery[0].indexOf(subquery[1]),
                                "supported column types are VARCHAR, SYMBOL and STRING, found: " + subquery[2]);
                    }
                }
            }
        });
    }

    @Test
    public void testSubqueryWithoutColumnsFails() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE empty_cols (x INT)");
            execute("ALTER TABLE empty_cols DROP COLUMN x");
            execute("CREATE TABLE t (sym SYMBOL)");
            execute("INSERT INTO t VALUES ('a'), ('b')");
            assertQuery("SELECT sym FROM t WHERE sym IN (SELECT * FROM empty_cols)")
                    .fails(32, "select must provide exactly one column");
            assertQuery("SELECT sym FROM t WHERE sym NOT IN (SELECT * FROM empty_cols)")
                    .fails(36, "select must provide exactly one column");
            assertQuery("SELECT sym IN (SELECT * FROM empty_cols) FROM t")
                    .fails(15, "select must provide exactly one column");
            assertQuery("SELECT sym FROM t WHERE sym IN (SELECT 'a'::SYMBOL)")
                    .returns("sym\na\n");
        });
    }

    @Test
    public void testSubqueryOfNoRowsHoldsNoNull() throws Exception {
        // a sub-query holds the values of its rows: NULL when a row holds NULL, and nothing when it returns no row, so IN
        // keeps no row and NOT IN every row, NULL included; a LEFT JOIN onto its rows answers the same
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, isym SYMBOL INDEX, sym SYMBOL) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t VALUES
                        ('2024-01-01T00:00:00Z', 'A', 'A'),
                        ('2024-01-01T00:00:01Z', NULL, NULL),
                        ('2024-01-01T00:00:02Z', 'B', 'B'),
                        ('2024-01-01T00:00:03Z', NULL, NULL),
                        ('2024-01-02T00:00:00Z', 'A', 'A')
                    """);
            execute("CREATE TABLE no_rows (s SYMBOL, v VARCHAR, st STRING)");
            execute("CREATE TABLE nulls (s SYMBOL, v VARCHAR, st STRING)");
            execute("INSERT INTO nulls VALUES (NULL, NULL, NULL), (NULL, NULL, NULL)");
            execute("CREATE TABLE mixed (s SYMBOL, v VARCHAR, st STRING)");
            execute("INSERT INTO mixed VALUES ('A', 'A', 'A'), (NULL, NULL, NULL)");
            for (String source : new String[]{"no_rows", "nulls", "mixed"}) {
                for (String column : new String[]{"NULL", "s", "v", "st"}) {
                    final String subquery = "SELECT " + column + " FROM " + source;
                    final String values = "(SELECT " + column + "::symbol k, 1 hit FROM " + source + ") d";
                    for (String col : new String[]{"isym", "sym"}) {
                        for (String op : new String[]{"IN", "NOT IN"}) {
                            final String matched = "SELECT DISTINCT t.ts, t." + col + " FROM t LEFT JOIN " + values + " ON t." + col + " = d.k WHERE d.hit "
                                    + ("IN".equals(op) ? "= 1" : "IS NULL") + " ORDER BY ts";
                            final String filter = col + " " + op + " (" + subquery + ")";
                            assertSqlCursors(matched, "SELECT ts, " + col + " FROM t WHERE " + filter);
                            assertSqlCursors(
                                    "SELECT max(ts) ts, " + col + " FROM (" + matched + ") GROUP BY " + col + " ORDER BY ts",
                                    "SELECT * FROM (SELECT ts, " + col + " FROM t WHERE " + filter + " LATEST ON ts PARTITION BY " + col + ") ORDER BY ts"
                            );
                            assertSqlCursors(
                                    "SELECT DISTINCT t.ts, d.hit IS " + ("IN".equals(op) ? "NOT " : "") + "NULL m FROM t LEFT JOIN " + values + " ON t." + col + " = d.k ORDER BY ts",
                                    "SELECT ts, " + filter + " m FROM t"
                            );
                        }
                    }
                }
            }
            assertQuery("SELECT NULL IN (SELECT NULL FROM no_rows) a, NULL NOT IN (SELECT NULL FROM no_rows) b, "
                    + "NULL IN (SELECT NULL FROM nulls) c, NULL NOT IN (SELECT NULL FROM nulls) d")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            a\tb\tc\td
                            false\ttrue\ttrue\tfalse
                            """);
        });
    }

    @Test
    public void testSubqueryOfNullColumnShowsInThePlan() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL) TIMESTAMP(ts) PARTITION BY DAY");
            execute("CREATE TABLE no_rows (s SYMBOL)");
            assertQuery("SELECT * FROM t WHERE sym IN (SELECT NULL FROM no_rows)")
                    .noLeakCheck()
                    .withBatchPlan("""
                            ---------------------------------------------
                            | Id | Operation        | Table   | Workers |
                            ---------------------------------------------
                            |* 0 | Table Scan       | t       |       1 |
                            |  1 | └─Subquery #1    |         |       1 |
                            |  2 |   └─Projection   |         |       1 |
                            |  3 |     └─Table Scan | no_rows |       1 |
                            ---------------------------------------------
                            
                              0 - filter: sym IN (subquery #1)
                              2 - columns: [null AS NULL]
                            
                            Note
                              - output ordered by ts
                            """)
                    .assertsPlan("""
                            Async Filter workers: 1
                              filter: sym in cursor\s
                                VirtualRecord
                                  functions: [null]
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: no_rows [state-shared]
                                PageFrame
                                    Row forward scan
                                    Frame forward scan on: t
                            """);
            assertQuery("SELECT ts, sym IN (SELECT NULL FROM no_rows) m FROM t")
                    .noLeakCheck()
                    .withBatchPlan("""
                            ---------------------------------------------
                            | Id | Operation        | Table   | Workers |
                            ---------------------------------------------
                            |  0 | Projection       |         |       1 |
                            |  1 | ├─Table Scan     | t       |       1 |
                            |  2 | └─Subquery #1    |         |       1 |
                            |  3 |   └─Projection   |         |       1 |
                            |  4 |     └─Table Scan | no_rows |       1 |
                            ---------------------------------------------
                            
                              0 - columns: [ts, sym IN (subquery #1) AS m]
                              3 - columns: [null AS NULL]
                            
                            Note
                              - output ordered by ts
                            """)
                    .assertsPlan("""
                            VirtualRecord
                              functions: [ts,sym in cursor\s
                                VirtualRecord
                                  functions: [null]
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: no_rows]
                                PageFrame
                                    Row forward scan
                                    Frame forward scan on: t
                            """);
        });
    }

    @Test
    public void testSubqueryThatLosesItsRowsHoldsNoNullOnTheNextRun() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, isym SYMBOL INDEX, sym SYMBOL) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t VALUES
                        ('2024-01-01T00:00:00Z', 'A', 'A'),
                        ('2024-01-01T00:00:01Z', NULL, NULL),
                        ('2024-01-01T00:00:02Z', 'B', 'B')
                    """);
            execute("CREATE TABLE src (k INT, s SYMBOL)");
            final String all = """
                    ts
                    2024-01-01T00:00:00.000000Z
                    2024-01-01T00:00:01.000000Z
                    2024-01-01T00:00:02.000000Z
                    """;
            final String nullRow = """
                    ts
                    2024-01-01T00:00:01.000000Z
                    """;
            final String notNull = """
                    ts
                    2024-01-01T00:00:00.000000Z
                    2024-01-01T00:00:02.000000Z
                    """;
            for (String col : new String[]{"isym", "sym"}) {
                for (String column : new String[]{"NULL", "s"}) {
                    execute("INSERT INTO src VALUES (1, NULL), (2, NULL)");
                    bindVariableService.clear();
                    bindVariableService.setInt(0, 0);
                    try (
                            RecordCursorFactory in = select("SELECT ts FROM t WHERE " + col + " IN (SELECT " + column + " FROM src WHERE k > $1)");
                            RecordCursorFactory notIn = select("SELECT ts FROM t WHERE " + col + " NOT IN (SELECT " + column + " FROM src WHERE k > $1)")
                    ) {
                        assertRowsOnly(in, nullRow);
                        assertRowsOnly(notIn, notNull);
                        // the variable leaves the sub-query no row
                        bindVariableService.setInt(0, 2);
                        assertRowsOnly(in, "ts\n");
                        assertRowsOnly(notIn, all);
                        bindVariableService.setInt(0, 0);
                        assertRowsOnly(in, nullRow);
                        assertRowsOnly(notIn, notNull);
                        // the table loses its rows
                        execute("TRUNCATE TABLE src");
                        assertRowsOnly(in, "ts\n");
                        assertRowsOnly(notIn, all);
                    }
                }
            }
        });
    }

    @Test
    public void testSubqueryOfNullsMatchesNullWithOrWithoutTheIndex() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, isym SYMBOL INDEX, sym SYMBOL, px DOUBLE) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t VALUES
                        ('2024-01-01T00:00:00Z', 'A', 'A', 1),
                        ('2024-01-01T00:00:01Z', NULL, NULL, 2),
                        ('2024-01-01T00:00:02Z', 'B', 'B', 3),
                        ('2024-01-01T00:00:03Z', NULL, NULL, 4)
                    """);
            final String nulls = """
                    ts
                    2024-01-01T00:00:01.000000Z
                    2024-01-01T00:00:03.000000Z
                    """;
            for (String sub : new String[]{"SELECT NULL", "SELECT NULL c UNION ALL SELECT NULL"}) {
                for (String col : new String[]{"isym", "sym"}) {
                    assertQuery("SELECT ts FROM t WHERE " + col + " IN (" + sub + ")")
                            .noLeakCheck()
                            .timestamp("ts")
                            .returns(nulls);
                    assertQuery("SELECT ts FROM t WHERE px < 0 OR " + col + " IN (" + sub + ")")
                            .noLeakCheck()
                            .timestamp("ts")
                            .returns(nulls);
                    assertQuery("SELECT ts FROM t WHERE " + col + " NOT IN (" + sub + ")")
                            .noLeakCheck()
                            .timestamp("ts")
                            .returns("""
                                    ts
                                    2024-01-01T00:00:00.000000Z
                                    2024-01-01T00:00:02.000000Z
                                    """);
                    assertQuery("SELECT ts, " + col + " IN (" + sub + ") m FROM t")
                            .noLeakCheck()
                            .timestamp("ts")
                            .expectSize()
                            .returns("""
                                    ts\tm
                                    2024-01-01T00:00:00.000000Z\tfalse
                                    2024-01-01T00:00:01.000000Z\ttrue
                                    2024-01-01T00:00:02.000000Z\tfalse
                                    2024-01-01T00:00:03.000000Z\ttrue
                                    """);
                    assertQuery("SELECT ts FROM t WHERE " + col + " IN (" + sub + ") LATEST ON ts PARTITION BY " + col)
                            .noLeakCheck()
                            .timestamp("ts")
                            .expectSize()
                            .returns("""
                                    ts
                                    2024-01-01T00:00:03.000000Z
                                    """);
                }
                assertQuery("SELECT ts FROM t WHERE isym IN (" + sub + ")")
                        .noLeakCheck()
                        .timestamp("ts")
                        .returns(nulls);
            }
        });
    }

    @Test
    public void testUnsupportedColumnType() throws Exception {
        assertQuery("select * from x where b in (select 12, rnd_str('RXGZ', 'HYRX', null) a from long_sequence(10))")
                .ddl("create table x as (" +
                        "select" +
                        " rnd_double(0)*100 a," +
                        " rnd_symbol(5,4,4,1) b," +
                        " timestamp_sequence(0, 100000000000) k" +
                        " from long_sequence(20)" +
                        ") timestamp(k) partition by DAY")
                .fails(35, "supported column types are VARCHAR, SYMBOL and STRING, found: INT");
    }

    private static void assertFailsAt(String sql, int position, String message) throws Exception {
        try {
            select(sql).close();
            Assert.fail(sql);
        } catch (SqlException e) {
            TestUtils.assertEquals(sql, message, e.getFlyweightMessage());
            Assert.assertEquals(sql, position, e.getPosition());
        }
    }

    private void assertBindVariableInCursor(String sql, String expectedAbc, String expectedZzz, String expectedNull) throws Exception {
        bindVariableService.clear();
        try (RecordCursorFactory factory = select(sql)) {
            bindVariableService.setStr(0, "abc");
            assertRowsOnly(factory, expectedAbc);
            bindVariableService.setStr(0, "zzz");
            assertRowsOnly(factory, expectedZzz);
            bindVariableService.setStr(0, null);
            assertRowsOnly(factory, expectedNull);
        }
    }

    private static CharSequence key(CharSequenceHashSet set, CharSequence value) {
        int index = set.keyIndex(value);
        Assert.assertTrue(index < 0);
        return set.keyAt(index);
    }

    private static boolean matches(Function function, CharSequence value) {
        return function.getBool(new Record() {
            @Override
            public CharSequence getSymA(int col) {
                return value;
            }
        });
    }

    private static Function newInFunction(TestCursorFactory rhs) throws SqlException {
        ObjList<Function> args = new ObjList<>();
        args.add(new SymbolFunction() {
            @Override
            public int getInt(Record rec) {
                throw new UnsupportedOperationException();
            }

            @Override
            public CharSequence getSymbol(Record rec) {
                return rec.getSymA(0);
            }

            @Override
            public CharSequence getSymbolB(Record rec) {
                return getSymbol(rec);
            }

            @Override
            public boolean isSymbolTableStatic() {
                return false;
            }

            @Override
            public CharSequence valueBOf(int key) {
                throw new UnsupportedOperationException();
            }

            @Override
            public CharSequence valueOf(int key) {
                throw new UnsupportedOperationException();
            }
        });
        args.add(new CursorFunction(rhs) {
            @Override
            public RecordCursorFactory getRecordCursorFactory() {
                rhs.fail(1);
                return super.getRecordCursorFactory();
            }

            @Override
            public void init(SymbolTableSource source, SqlExecutionContext context) {
                rhs.initCount++;
            }
        });
        return new InSymbolCursorFunctionFactory().newInstance(0, args, new IntList(), configuration, sqlExecutionContext);
    }

    private static CharSequence plan(Function function) {
        final TextPlanSink sink = new TextPlanSink();
        sink.val(function);
        return sink.getSink();
    }

    private static CharSequenceHashSet valueSet(Function function) {
        return ((InSymbolCursorFunctionFactory.StrInCursorFunc) function).getValueSet();
    }

    private static class CopyCountingSequence implements CharSequence {
        private int copyCount;
        private String value = "";

        @Override
        public char charAt(int index) {
            return value.charAt(index);
        }

        @Override
        public int length() {
            return value.length();
        }

        @Override
        public CharSequence subSequence(int start, int end) {
            throw new UnsupportedOperationException();
        }

        @Override
        public String toString() {
            copyCount++;
            return new String(value.toCharArray());
        }
    }

    private static class TestCursorFactory extends AbstractRecordCursorFactory {
        private final CopyCountingSequence flyweight = new CopyCountingSequence();
        private final Utf8StringSink utf8 = new Utf8StringSink();
        private final ObjList<String> values = new ObjList<>();
        private int closeCount;
        private int closeFactoryCount;
        private int failure;
        private int initCount;
        private int openCount;

        private TestCursorFactory(int type) {
            super(metadata(type));
        }

        @Override
        public RecordCursor getCursor(SqlExecutionContext executionContext) {
            openCount++;
            fail(2);
            return new RecordCursor() {
                private final Record record = new Record() {
                    @Override
                    public CharSequence getStrA(int col) {
                        return flyweight.value == null ? null : flyweight;
                    }

                    @Override
                    public CharSequence getSymA(int col) {
                        return getStrA(col);
                    }

                    @Override
                    public Utf8Sequence getVarcharA(int col) {
                        return flyweight.value == null ? null : utf8;
                    }
                };
                private int row;

                @Override
                public void close() {
                    closeCount++;
                    flyweight.value = "closed";
                    utf8.clear();
                    fail(4);
                }

                @Override
                public Record getRecord() {
                    return record;
                }

                @Override
                public Record getRecordB() {
                    throw new UnsupportedOperationException();
                }

                @Override
                public boolean hasNext() {
                    if (row == 1) {
                        fail(3);
                    }
                    if (row == values.size()) {
                        return false;
                    }
                    flyweight.value = values.getQuick(row++);
                    utf8.clear();
                    if (flyweight.value != null) {
                        utf8.put(flyweight.value);
                    }
                    return true;
                }

                @Override
                public long preComputedStateSize() {
                    return 0;
                }

                @Override
                public void recordAt(Record record, long atRowId) {
                    throw new UnsupportedOperationException();
                }

                @Override
                public long size() {
                    return values.size();
                }

                @Override
                public void toTop() {
                    row = 0;
                }
            };
        }

        @Override
        public boolean recordCursorSupportsRandomAccess() {
            return false;
        }

        @Override
        protected void _close() {
            closeFactoryCount++;
        }

        private static GenericRecordMetadata metadata(int type) {
            GenericRecordMetadata metadata = new GenericRecordMetadata();
            metadata.add(new TableColumnMetadata("s", type, IndexType.NONE, 0, false, null));
            return metadata;
        }

        private void fail(int at) {
            if (failure == at) {
                throw new IllegalStateException("failure " + at);
            }
        }
    }
}
