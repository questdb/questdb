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

import io.questdb.PropertyKey;
import io.questdb.cairo.AbstractRecordCursorFactory;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.GenericRecordMetadata;
import io.questdb.cairo.IndexType;
import io.questdb.cairo.TableColumnMetadata;
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.sql.BindVariableService;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.functions.CursorFunction;
import io.questdb.griffin.engine.functions.SymbolFunction;
import io.questdb.griffin.engine.functions.bool.InSymbolCursorFunctionFactory;
import io.questdb.griffin.engine.functions.test.TestTimestampCounterFactory;
import io.questdb.mp.WorkerPool;
import io.questdb.std.CharSequenceHashSet;
import io.questdb.std.IntList;
import io.questdb.std.ObjList;
import io.questdb.std.str.Utf8Sequence;
import io.questdb.std.str.Utf8String;
import io.questdb.std.str.Utf8StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.griffin.engine.functions.test.SubQueryWorkerCloneAssert;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

public class InSymbolCursorFunctionFactoryTest extends AbstractCairoTest {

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
                    .returns("matched\ntrue\ntrue\ntrue\ntrue\ntrue\nfalse\n");
        });
    }

    @Test
    public void testIsStableWithinCursorFollowsValueArgument() throws Exception {
        // The IN function runs its sub-query once per cursor and hands the result to the worker clones, so the value
        // argument alone decides whether it is stable within a cursor, whether its symbol table is static, as a
        // symbol column's is, or not, as a symbol expression's is. A value stable within a cursor only, as a CASE over
        // a sub-query is, keeps it stable within a cursor. The sub-query's factory proves nothing, which keeps the
        // function unstable within an execution.
        assertMemoryLeak(() -> {
            for (boolean isStatic : new boolean[]{false, true}) {
                // whether the value is stable within a cursor and within an execution
                for (boolean[] valueStability : new boolean[][]{{false, false}, {true, false}, {true, true}}) {
                    final ObjList<Function> args = new ObjList<>();
                    args.add(new StubSymbolFunction(isStatic, valueStability[0], valueStability[1]));
                    args.add(new CursorFunction(new TestCursorFactory(ColumnType.SYMBOL)));
                    try (Function function = new InSymbolCursorFunctionFactory().newInstance(0, args, new IntList(), configuration, sqlExecutionContext)) {
                        Assert.assertEquals(isStatic ? "SymbolInCursorFunc" : "StrInCursorFunc", function.getClass().getSimpleName());
                        Assert.assertEquals(valueStability[0], function.isStableWithinCursor());
                        Assert.assertFalse(function.isStableWithinExecution());
                    }
                }
            }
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
    public void testUnprovenSubQueryNullAndEmptySetsOnParallelFilter() throws Exception {
        // An IN sub-query, whose DISTINCT does not prove itself stable within an execution, runs in the parallel
        // filter, whose worker clones of a symbol cast share its set. A NULL in the set matches the row whose symbol
        // is NULL, through a symbol column and through a cast, NOT IN keeps the other rows, an empty set matches no
        // row and its NOT IN every row, and a constant or a bind variable on the left tests one value against the
        // set {A, NULL}.
        runWithPool((compiler, ctx) -> {
            execute(compiler, "CREATE TABLE t (id INT, sym SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY", ctx);
            execute(compiler, "INSERT INTO t VALUES (1, NULL, 0), (2, 'A', 1000000), (3, 'B', 2000000), (4, 'C', 3000000)", ctx);
            execute(compiler, "CREATE TABLE dim (sym SYMBOL, grp INT)", ctx);
            execute(compiler, "INSERT INTO dim VALUES ('A', 1), (NULL, 1), ('C', 0)", ctx);
            final String set = "(SELECT DISTINCT sym FROM dim WHERE grp > 0)";
            final String empty = "(SELECT DISTINCT sym FROM dim WHERE grp > 9)";
            final String[][] cases = {
                    {"sym IN " + set, "id\n1\n2\n"},
                    {"sym::STRING::SYMBOL IN " + set, "id\n1\n2\n"},
                    {"NOT (sym IN " + set + ")", "id\n3\n4\n"},
                    {"NOT (sym::STRING::SYMBOL IN " + set + ")", "id\n3\n4\n"},
                    {"sym::STRING::SYMBOL IN " + empty, "id\n"},
                    {"NOT (sym::STRING::SYMBOL IN " + empty + ")", "id\n1\n2\n3\n4\n"},
                    {"'A'::SYMBOL IN " + set, "id\n1\n2\n3\n4\n"},
                    {"'B'::SYMBOL IN " + set, "id\n"},
            };
            for (String[] c : cases) {
                assertQuery("SELECT id FROM t WHERE " + c[0])
                        .withContext(ctx)
                        .noLeakCheck()
                        .withPlanContaining("Async Filter workers: 4")
                        .withPlanNotContaining("Filter filter: ")
                        .returns(c[1]);
            }
            final BindVariableService bindVariableService = ctx.getBindVariableService();
            bindVariableService.clear();
            bindVariableService.setStr(0, "A");
            assertQuery("SELECT id FROM t WHERE $1::SYMBOL IN " + set)
                    .withContext(ctx)
                    .noLeakCheck()
                    .withPlanContaining("Async Filter workers: 4")
                    .withPlanNotContaining("Filter filter: ")
                    .returns("id\n1\n2\n3\n4\n");
            bindVariableService.setStr(0, "B");
            assertQuery("SELECT id FROM t WHERE $1::SYMBOL IN " + set)
                    .withContext(ctx)
                    .noLeakCheck()
                    .withPlanContaining("Async Filter workers: 4")
                    .withPlanNotContaining("Filter filter: ")
                    .returns("id\n");
            bindVariableService.clear();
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
                .fails(24, "supported column types are VARCHAR, SYMBOL and STRING, found: INT");
    }

    @Test
    public void testWorkerCloneEvaluatesFrameWithDonatedUnprovenSubQueryState() throws Exception {
        // The DISTINCT of the sub-query does not prove itself stable within an execution, yet the IN predicate runs
        // in the parallel filter, under count() and taken over by a keyed parallel GROUP BY. The query thread runs the
        // sub-query once, reading the two rows of src, and every worker clone reads the set {A, B} it hands over:
        // the clone's answer must match the value, 1.0 for A and B and 0.0 for C and D.
        runWithPool((compiler, ctx) -> {
            execute(compiler, "CREATE TABLE src (ts TIMESTAMP, sym SYMBOL)", ctx);
            execute(compiler, "INSERT INTO src VALUES (0, 'A'), (1, 'B')", ctx);
            execute(
                    compiler,
                    "CREATE TABLE t AS (" +
                            "  SELECT x, (CASE x % 4 WHEN 0 THEN 'A' WHEN 1 THEN 'B' WHEN 2 THEN 'C' ELSE 'D' END)::SYMBOL sym," +
                            "  timestamp_sequence(0, 1_000_000) ts" +
                            "  FROM long_sequence(10_000)" +
                            ") TIMESTAMP(ts) PARTITION BY DAY",
                    ctx
            );
            final String filter = "test_worker_clone("
                    + "sym::STRING::SYMBOL IN (SELECT DISTINCT sym FROM src WHERE test_timestamp_counter(ts) >= 0), "
                    + "CASE WHEN sym IN ('A', 'B') THEN 1.0 ELSE 0.0 END"
                    + ")";
            // A and B take half of x from 1 to 10_000, 2_500 rows each
            SubQueryWorkerCloneAssert.assertClonesShareSubQueryResult(
                    compiler, ctx, "SELECT count() c FROM t WHERE " + filter, 5, 0.5, 10_000,
                    TestTimestampCounterFactory.COUNTER, 2, "c\n5000\n"
            );
            SubQueryWorkerCloneAssert.assertClonesShareSubQueryResult(
                    compiler, ctx, "SELECT sym, count() c FROM t WHERE " + filter + " GROUP BY sym ORDER BY sym", 9, 0.5, 10_000,
                    TestTimestampCounterFactory.COUNTER, 2, "sym\tc\nA\t2500\nB\t2500\n"
            );
        });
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

    private static CharSequenceHashSet valueSet(Function function) {
        return ((InSymbolCursorFunctionFactory.StrInCursorFunc) function).getValueSet();
    }

    // Runs the body against four workers, with the parallel filter in 1_000-row page frames and the dev-mode test
    // functions enabled.
    private void runWithPool(WorkerPoolRunnable body) throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_PARALLEL_GROUPBY_ENABLED, "true");
        setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 1000);
        setProperty(PropertyKey.CAIRO_PAGE_FRAME_SHARD_COUNT, 4);
        setProperty(PropertyKey.DEV_MODE_ENABLED, "true");
        assertMemoryLeak(() -> {
            try (WorkerPool pool = new TestWorkerPool(4, TestUtils.getWorkerPoolMode(TestUtils.generateRandom(LOG)))) {
                TestUtils.execute(pool, (_, compiler, ctx) -> body.run(compiler, ctx), configuration, LOG);
            }
        });
    }

    @FunctionalInterface
    private interface WorkerPoolRunnable {
        void run(SqlCompiler compiler, SqlExecutionContext ctx) throws Exception;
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

    private static class StubSymbolFunction extends SymbolFunction {
        private final boolean isStableWithinCursor;
        private final boolean isStableWithinExecution;
        private final boolean isStatic;

        private StubSymbolFunction(boolean isStatic, boolean isStableWithinCursor, boolean isStableWithinExecution) {
            this.isStatic = isStatic;
            this.isStableWithinCursor = isStableWithinCursor;
            this.isStableWithinExecution = isStableWithinExecution;
        }

        @Override
        public int getInt(Record rec) {
            throw new UnsupportedOperationException();
        }

        @Override
        public CharSequence getSymbol(Record rec) {
            throw new UnsupportedOperationException();
        }

        @Override
        public CharSequence getSymbolB(Record rec) {
            throw new UnsupportedOperationException();
        }

        @Override
        public boolean isStableWithinCursor() {
            return isStableWithinCursor;
        }

        @Override
        public boolean isStableWithinExecution() {
            return isStableWithinExecution;
        }

        @Override
        public boolean isSymbolTableStatic() {
            return isStatic;
        }

        @Override
        public CharSequence valueBOf(int key) {
            throw new UnsupportedOperationException();
        }

        @Override
        public CharSequence valueOf(int key) {
            throw new UnsupportedOperationException();
        }
    }

    private static class TestCursorFactory extends AbstractRecordCursorFactory {
        private final CopyCountingSequence flyweight = new CopyCountingSequence();
        private final Utf8StringSink utf8 = new Utf8StringSink();
        private final ObjList<String> values = new ObjList<>();
        private int closeCount;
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
