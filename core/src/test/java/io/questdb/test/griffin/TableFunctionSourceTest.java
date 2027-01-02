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

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.GenericRecordMetadata;
import io.questdb.cairo.ImplicitCastException;
import io.questdb.cairo.TableColumnMetadata;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.security.AllowAllSecurityContext;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.FunctionFactory;
import io.questdb.griffin.FunctionFactoryDescriptor;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompilerImpl;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.engine.EmptyTableRecordCursorFactory;
import io.questdb.griffin.engine.functions.CursorFunction;
import io.questdb.griffin.engine.functions.catalogue.AbstractEmptyCatalogueFunctionFactory;
import io.questdb.griffin.engine.functions.catalogue.InformationSchemaFunctionFactory;
import io.questdb.griffin.engine.functions.catalogue.PgIndexFunctionFactory;
import io.questdb.griffin.plan.logical.FunctionSourcePlan;
import io.questdb.griffin.plan.logical.LogicalPlan;
import io.questdb.griffin.plan.logical.TreeWalk;
import io.questdb.std.Chars;
import io.questdb.std.IntList;
import io.questdb.std.LowerCaseCharSequenceObjHashMap;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.Rnd;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils;
import io.questdb.test.tools.TestUtils.CursorFunctionFactory;
import org.jetbrains.annotations.NotNull;
import org.junit.Assert;
import org.junit.Test;

public class TableFunctionSourceTest extends AbstractCairoTest {
    @Test
    public void testCatalogueSourcesPruneAndMaterializeSort() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE lp_a (id INT,ts TIMESTAMP) TIMESTAMP(ts)");
            execute("CREATE TABLE lp_b (id INT)");
            assertFunctionSource("SELECT table_name FROM tables() ORDER BY table_name", "table_name\nlp_a\nlp_b\n", 1);
            assertFunctionSource("SELECT \"column\",type FROM table_columns('lp_a') ORDER BY \"column\"", "column\ttype\nid\tINT\nts\tTIMESTAMP\n", 2);
            assertFunctionSource("SELECT typname FROM pg_type() WHERE oid=23", "typname\nint4\n", 24);
            assertFunctionSource("SELECT typname FROM pg_catalog.pg_type() WHERE oid=23", "typname\nint4\n", 24);
        });
    }

    @Test
    public void testCatalogueSourcesWithoutParentheses() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE lp_catalogue (id INT)");
            assertFunctionSource("SELECT table_name FROM tables ORDER BY table_name", "table_name\nlp_catalogue\n", 1);
            assertFunctionSource("SELECT typname FROM pg_type WHERE oid=23", "typname\nint4\n", 24);
            assertFunctionSource("SELECT p.typname FROM pg_catalog.pg_type p WHERE p.oid=23", "typname\nint4\n", 24);
        });
    }

    @Test
    public void testDecorrelatedCopyOfEmptySourceStaysEmpty() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, x LONG) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO t VALUES ('2024-01-01', 1), ('2024-01-02', 2)");
            execute("CREATE TABLE z (k LONG)");
            execute("INSERT INTO z VALUES (1)");
            // the LATERAL join reads columns of both inputs, so decorrelation copies both for its domain
            final String sql = "SELECT s.x, l.c FROM information_schema._pg_expandarray(ARRAY[1.0]) s CROSS JOIN z"
                    + " JOIN LATERAL (SELECT count() c FROM t WHERE t.x = s.x AND t.x >= z.k) l";
            try (
                    SqlCompilerImpl compiler = new SqlCompilerImpl(engine);
                    RecordCursorFactory ignored = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory()
            ) {
                final ObjList<FunctionSourcePlan> sources = new ObjList<>();
                compiler.getPlanForTesting().walkTopDown(plan -> {
                    if (plan instanceof FunctionSourcePlan source) {
                        sources.add(source);
                    }
                    return TreeWalk.CONTINUE;
                });
                Assert.assertEquals(2, sources.size());
                Assert.assertTrue(sources.getQuick(0).isEmpty());
                Assert.assertTrue(sources.getQuick(1).isEmpty());
            }
            assertQuery(sql).noLeakCheck().noRandomAccess().returns("x\tc\n");
        });
    }

    @Test
    public void testDecorrelatedShowSourceListsTablesOnce() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE lp_a (id INT)");
            execute("INSERT INTO lp_a VALUES (1), (2), (3), (4), (5)");
            execute("CREATE TABLE lp_bb (id INT)");
            execute("CREATE TABLE z (k INT)");
            execute("INSERT INTO z VALUES (1)");
            // SHOW TABLES may list other tables when it runs again, so the domain reads the rows the master listed
            final String sql = """
                    SELECT s.table_name, l.c FROM (SHOW TABLES) s CROSS JOIN z
                    JOIN LATERAL (SELECT count() c FROM lp_a WHERE length(s.table_name) > id AND id >= z.k) l
                    ORDER BY s.table_name""";
            try (
                    SqlCompilerImpl compiler = new SqlCompilerImpl(engine);
                    RecordCursorFactory ignored = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory()
            ) {
                final ObjList<FunctionSourcePlan> sources = new ObjList<>();
                compiler.getPlanForTesting().walkTopDown(plan -> {
                    if (plan instanceof FunctionSourcePlan source) {
                        sources.add(source);
                    }
                    return TreeWalk.CONTINUE;
                });
                Assert.assertEquals(1, sources.size());
            }
            assertQuery(sql)
                    .noLeakCheck()
                    .withBatchPlanContaining("Shared Result #1", "Shared Read #1", "rows: stored for 2 readers")
                    .withPlanContaining("(Shared)")
                    .returns("""
                            table_name\tc
                            lp_a\t3
                            lp_bb\t4
                            z\t0
                            """);
        });
    }

    @Test
    public void testTableNameTakesPrecedenceOverCatalogueFunction() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE tables (id INT)");
            execute("INSERT INTO tables VALUES (42)");
            try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                try (RecordCursorFactory factory = compiler.compile("SELECT id FROM tables", sqlExecutionContext).getRecordCursorFactory()) {
                    assertRowsOnly(factory, "id\n42\n");
                }
            }
            assertFunctionSource("SELECT table_name FROM tables()", "table_name\ntables\n", 1);
        });
    }

    @Test
    public void testUnresolvedTableNamesKeepDiagnosticsAndCompilerRemainsReusable() throws Exception {
        assertMemoryLeak(() -> {
            try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                final ObjList<String> statements = new ObjList<>();
                statements.add("SELECT * FROM lp_missing");
                statements.add("SELECT * FROM long_sequence");
                statements.add("SELECT * FROM table_columns");
                for (int i = 0, n = statements.size(); i < n; i++) {
                    final String sql = statements.getQuick(i);
                    final String message;
                    final int position;
                    try {
                        compiler.compile(sql, sqlExecutionContext);
                        throw new AssertionError("expected missing table");
                    } catch (SqlException e) {
                        message = e.getFlyweightMessage().toString();
                        position = e.getPosition();
                    }
                    try {
                        compiler.compile(sql, sqlExecutionContext);
                        Assert.fail("expected missing table");
                    } catch (SqlException e) {
                        Assert.assertEquals(position, e.getPosition());
                        TestUtils.assertEquals(message, e.getFlyweightMessage());
                    }
                }
                try (RecordCursorFactory factory = compiler.compile("SELECT typname FROM pg_type WHERE oid=23", sqlExecutionContext).getRecordCursorFactory()) {
                    assertRowsOnly(factory, "typname\nint4\n");
                }
            }
        });
    }

    @Test
    public void testEmptyCatalogueFactoriesDeclareNoRows() throws Exception {
        assertMemoryLeak(() -> {
            final LowerCaseCharSequenceObjHashMap<ObjList<FunctionFactoryDescriptor>> factories = engine.getFunctionFactoryCache().getFactories();
            final ObjList<CharSequence> names = factories.keys();
            final ObjList<Class<?>> stubs = new ObjList<>();
            for (int i = 0, n = names.size(); i < n; i++) {
                final ObjList<FunctionFactoryDescriptor> descriptors = factories.get(names.getQuick(i));
                for (int j = 0, m = descriptors.size(); j < m; j++) {
                    final FunctionFactory factory = descriptors.getQuick(j).getFactory();
                    if (factory instanceof AbstractEmptyCatalogueFunctionFactory) {
                        final Function function = factory.newInstance(0, new ObjList<>(), new IntList(), configuration, sqlExecutionContext);
                        try {
                            Assert.assertTrue(factory.getSignature(), function.getRecordCursorFactory().isEmpty());
                        } finally {
                            Misc.free(function);
                        }
                        stubs.add(factory.getClass());
                    }
                }
            }
            Assert.assertTrue(stubs.contains(InformationSchemaFunctionFactory.class));
            Assert.assertTrue(stubs.contains(PgIndexFunctionFactory.class));
            assertSourceEmpty("SELECT * FROM pg_catalog.pg_index()", true);
            assertSourceEmpty("SELECT * FROM pg_catalog.pg_class()", false);
        });
    }

    @Test
    public void testFactorySurvivesCompilerReuseAndClose() throws Exception {
        assertMemoryLeak(() -> {
            RecordCursorFactory retained = null;
            try {
                try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                    retained = compiler.compile("SELECT x+1 AS v FROM long_sequence(4) ORDER BY v DESC LIMIT 2", sqlExecutionContext)
                            .getRecordCursorFactory();
                    try (RecordCursorFactory other = compiler.compile("SELECT 7 AS value", sqlExecutionContext).getRecordCursorFactory()) {
                        assertRowsOnly(other, "value\n7\n");
                    }
                    compiler.clear();
                    assertRowsOnly(retained, "v\n5\n4\n");
                }
                assertRowsOnly(retained, "v\n5\n4\n");
            } finally {
                Misc.free(retained);
            }
        });
    }

    @Test
    public void testFailedProjectionConstructionClosesSource() throws Exception {
        assertMemoryLeak(() -> {
            final GenericRecordMetadata metadata = new GenericRecordMetadata();
            metadata.add(new TableColumnMetadata("unused", ColumnType.INT));
            metadata.add(new TableColumnMetadata("value", ColumnType.LONG));
            final int[] closeCount = {0};
            final RuntimeException failure = new RuntimeException("random access lookup failed");
            final EmptyTableRecordCursorFactory source = new EmptyTableRecordCursorFactory(metadata) {
                @Override
                public boolean recordCursorSupportsRandomAccess() {
                    throw failure;
                }

                @Override
                protected void _close() {
                    closeCount[0]++;
                    super._close();
                }
            };
            registerSource(new CursorFunction(source));
            try {
                final RuntimeException actual = Assert.assertThrows(RuntimeException.class, () -> select("SELECT value FROM lp_fn_source()"));
                Assert.assertSame(failure, actual);
            } finally {
                unregisterSource();
            }
            Assert.assertEquals(1, closeCount[0]);
        });
    }

    @Test
    public void testNoFromUsesOneRowFunctionSource() throws Exception {
        assertMemoryLeak(() -> {
            assertFunctionSource("SELECT 7 AS value,TRUE AS enabled", "value\tenabled\n7\ttrue\n", 1);
            assertFunctionSource("SELECT 7 AS value FROM long_sequence(3)", "value\n7\n7\n7\n", 1);
        });
    }

    @Test
    public void testPreparationFailureClosesBorrowedFactoryThroughWrapper() throws Exception {
        assertMemoryLeak(() -> {
            final GenericRecordMetadata metadata = new GenericRecordMetadata();
            metadata.add(new TableColumnMetadata("nested", ColumnType.RECORD));
            final int[] closeCounts = {0, 0};
            final EmptyTableRecordCursorFactory source = new EmptyTableRecordCursorFactory(metadata) {
                @Override
                protected void _close() {
                    closeCounts[0]++;
                    super._close();
                }
            };
            final CursorFunction wrapper = new CursorFunction(source) {
                @Override
                public void close() {
                    closeCounts[1]++;
                    super.close();
                }
            };
            registerSource(wrapper);
            try {
                final IllegalStateException e = Assert.assertThrows(IllegalStateException.class, () -> select("SELECT * FROM lp_fn_source()"));
                TestUtils.assertContains(e.getMessage(), "table function returned a RECORD column");
            } finally {
                unregisterSource();
            }
            Assert.assertEquals(1, closeCounts[0]);
            Assert.assertEquals(1, closeCounts[1]);
        });
    }

    @Test
    public void testPreparedWrapperOwnershipTransfer() throws Exception {
        assertMemoryLeak(() -> {
            final GenericRecordMetadata metadata = new GenericRecordMetadata();
            metadata.add(new TableColumnMetadata("unused", ColumnType.INT));
            metadata.add(new TableColumnMetadata("value", ColumnType.LONG));
            final int[] closeCounts = {0, 0};
            final EmptyTableRecordCursorFactory source = new EmptyTableRecordCursorFactory(metadata) {
                @Override
                protected void _close() {
                    closeCounts[0]++;
                    super._close();
                }
            };
            final CursorFunction wrapper = new CursorFunction(source) {
                @Override
                public void close() {
                    closeCounts[1]++;
                    super.close();
                }
            };
            registerSource(wrapper);
            try {
                try (RecordCursorFactory result = select("SELECT value FROM lp_fn_source()")) {
                    Assert.assertEquals(0, closeCounts[0]);
                    Assert.assertEquals(0, closeCounts[1]);
                    Assert.assertEquals(1, result.getMetadata().getColumnCount());
                    TestUtils.assertEquals("value", result.getMetadata().getColumnName(0));
                    assertRowsOnly(result, "value\n");
                }
                Assert.assertEquals(1, closeCounts[0]);
                Assert.assertEquals(0, closeCounts[1]);
            } finally {
                unregisterSource();
            }
        });
    }

    @Test
    public void testSelectListSourceArgumentColumns() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, x INT, s STRING, arr DOUBLE[]) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO t VALUES ('2024-01-01', 1, 'a', ARRAY[1.0]), ('2024-01-02', 2, 'b', ARRAY[2.0])");
            // the call joins the input once, so only a call whose immediate factory ignores its arguments accepts
            // a column of the input; _pg_expandarray() returns no rows, which empties the join
            assertQuery("SELECT x, (information_schema._pg_expandarray(x)).n AS n FROM t")
                    .noLeakCheck().noRandomAccess().returns("x\tn\n");
            assertQuery("SELECT x, (INFORMATION_SCHEMA._PG_EXPANDARRAY(X)).n AS n FROM t")
                    .noLeakCheck().noRandomAccess().returns("x\tn\n");
            assertQuery("SELECT a.x, (information_schema._pg_expandarray(a.x)).n AS n FROM t a")
                    .noLeakCheck().noRandomAccess().returns("x\tn\n");
            assertQuery("SELECT (information_schema._pg_expandarray(x)).n AS n FROM (SELECT x FROM t)")
                    .noLeakCheck().noRandomAccess().returns("n\n");
            assertQuery("SELECT x, (information_schema._pg_expandarray(arr)).n AS n FROM t")
                    .noLeakCheck().noRandomAccess().returns("x\tn\n");
            // reusing a CTE with an array column re-instantiates the bound call over emptySchema
            assertQuery("""
                    WITH c AS (SELECT x, (information_schema._pg_expandarray(arr)).n AS n FROM t)
                    SELECT x, n FROM c UNION ALL SELECT x, n FROM c
                    """).noLeakCheck().noRandomAccess().returns("x\tn\n");
            assertQuery("SELECT a.x, information_schema._pg_expandarray(b.s) AS k FROM t a JOIN t b ON a.x = b.x")
                    .noLeakCheck().noRandomAccess().returns("x\tk\n");
            assertQuery(
                    "SELECT (information_schema._pg_expandarray(information_schema._pg_expandarray(x))).n AS n FROM t"
            ).noLeakCheck().noRandomAccess().returns("n\n");
            // a scalar call whose value no argument decides ignores its arguments too
            assertQuery("SELECT x, (information_schema._pg_expandarray(format_type(x, 1))).n AS n FROM t")
                    .noLeakCheck().noRandomAccess().returns("x\tn\n");
            assertQuery("SELECT x, (information_schema._pg_expandarray(pg_get_expr(s, x))).n AS n FROM t")
                    .noLeakCheck().noRandomAccess().returns("x\tn\n");
            assertQuery("SELECT x, (information_schema._pg_expandarray(pg_catalog.pg_get_userbyid(x))).n AS n FROM t")
                    .noLeakCheck().noRandomAccess().returns("x\tn\n");
            assertError("SELECT table_partitions(s) FROM t", "s)", "constant expected");
            assertError("SELECT read_parquet(s) FROM t", "s)", "constant expected");
            // nested non-ignoring calls must not receive a substituted constant for an input column
            assertError(
                    "SELECT information_schema._pg_expandarray(long_sequence(x)) FROM t",
                    "x))",
                    "constant expected"
            );
            assertError(
                    "SELECT information_schema._pg_expandarray(table_partitions(s)) FROM t",
                    "s))",
                    "constant expected"
            );
            assertError(
                    "SELECT information_schema._pg_expandarray(read_parquet(s)) FROM t",
                    "s))",
                    "constant expected"
            );
            assertError("SELECT information_schema._pg_expandarray(length(s)) FROM t", "s))", "constant expected");
            assertError("SELECT information_schema._pg_expandarray(length(x)) FROM t", "x))", "constant expected");
            assertError("SELECT information_schema._pg_expandarray(arr[1]) FROM t", "arr[1]", "constant expected");
            assertError(
                    "SELECT information_schema._pg_expandarray(no_such_func(x)) FROM t",
                    "x))",
                    "constant expected"
            );
            // a name resolves as in the rest of the SELECT list, over the input alone
            assertError("SELECT information_schema._pg_expandarray(nosuch) FROM t", "nosuch", "Invalid column: nosuch");
            assertError(
                    "SELECT information_schema._pg_expandarray(t.nosuch) FROM t",
                    "t.nosuch",
                    "Invalid column: t.nosuch"
            );
            assertError("SELECT information_schema._pg_expandarray(z.x) FROM t", "z.x", "Invalid table name or alias");
            assertError(
                    "SELECT information_schema._pg_expandarray(x) FROM t a JOIN t b ON a.x = b.x",
                    "x)",
                    "Ambiguous column [name=x]"
            );
            assertError("SELECT information_schema._pg_expandarray(1) k, information_schema._pg_expandarray(k) FROM t",
                    "k)", "Invalid column: k");
            assertError(
                    "SELECT * FROM t JOIN LATERAL "
                            + "(SELECT information_schema._pg_expandarray(t.s) FROM long_sequence(1)) l",
                    "t.s",
                    "constant expected"
            );
            assertError(
                    "SELECT * FROM t JOIN LATERAL "
                            + "(SELECT information_schema._pg_expandarray(s) FROM long_sequence(1)) l",
                    "s)",
                    "constant expected"
            );
        });
    }

    @Test
    public void testSelectListSourceColumnAuthorization() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (x INT, secret INT)");
            execute("INSERT INTO t VALUES (1, 100)");
            final String denial = "permission denied [column=secret]";
            final AllowAllSecurityContext denySecretCtx = new AllowAllSecurityContext() {
                @Override
                public void authorizeSelect(TableToken tableToken, @NotNull ObjList<CharSequence> columnNames) {
                    if ("t".equals(tableToken.getTableName())) {
                        for (int i = 0, n = columnNames.size(); i < n; i++) {
                            if (Chars.equalsIgnoreCase(columnNames.getQuick(i), "secret")) {
                                throw CairoException.authorization().put(denial);
                            }
                        }
                    }
                }
            };
            try (
                    SqlExecutionContext denySecret = new SqlExecutionContextImpl(engine, 1)
                            .with(denySecretCtx, bindVariableService, null, -1, null)
            ) {
                assertQuery("SELECT x, (information_schema._pg_expandarray(x)).n AS n FROM t")
                        .withContext(denySecret).noLeakCheck().noRandomAccess().returns("x\tn\n");
                assertQuery("SELECT x, (information_schema._pg_expandarray(secret)).n AS n FROM t")
                        .withContext(denySecret).noLeakCheck().failsWith(denial);
                assertQuery("SELECT (information_schema._pg_expandarray(y)).n AS n FROM (SELECT secret AS y FROM t)")
                        .withContext(denySecret).noLeakCheck().failsWith(denial);
            }
        });
    }

    @Test
    public void testSelectListSourceReadsInputColumnAsTypedNull() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (x INT, s STRING, arr DOUBLE[])");
            execute("INSERT INTO t VALUES (1, 'a', ARRAY[1.0]), (2, 'b', ARRAY[2.0])");
            final String name = "information_schema._pg_expandarray";
            final LowerCaseCharSequenceObjHashMap<ObjList<FunctionFactoryDescriptor>> factories =
                    engine.getFunctionFactoryCache().getFactories();
            final ObjList<FunctionFactoryDescriptor> original = factories.get(name);
            final IntList argumentTypes = new IntList();
            final ObjList<FunctionFactoryDescriptor> descriptors = new ObjList<>();
            descriptors.add(new FunctionFactoryDescriptor(new FunctionFactory() {
                @Override
                public String getSignature() {
                    return name + "(V)";
                }

                @Override
                public boolean isArgumentIgnoring() {
                    return true;
                }

                @Override
                public boolean isCursor() {
                    return true;
                }

                @Override
                public boolean isRuntimeConstant() {
                    return true;
                }

                @Override
                public Function newInstance(
                        int position,
                        ObjList<Function> args,
                        IntList argPositions,
                        CairoConfiguration configuration,
                        SqlExecutionContext executionContext
                ) throws SqlException {
                    for (int i = 0, n = args.size(); i < n; i++) {
                        final Function argument = args.getQuick(i);
                        final boolean isNull = argument.isNullConstant()
                                || ColumnType.isArray(argument.getType())
                                && argument.isConstant()
                                && argument.getArray(null).isNull();
                        argumentTypes.add(isNull ? argument.getType() : -1);
                    }
                    Misc.freeObjList(args);
                    return original.getQuick(0).getFactory().newInstance(
                            position, new ObjList<>(), new IntList(), configuration, executionContext
                    );
                }
            }));
            factories.put(name, descriptors);
            final QueryEngine previous = sqlExecutionContext.getQueryEngine();
            try {
                for (QueryEngine queryEngine : QueryEngine.values()) {
                    argumentTypes.clear();
                    sqlExecutionContext.setQueryEngine(queryEngine);
                    assertQuery("SELECT x, (information_schema._pg_expandarray(x, s, arr)).n AS n FROM t")
                            .noLeakCheck().noRandomAccess().returns("x\tn\n");
                    Assert.assertEquals(3, argumentTypes.size());
                    Assert.assertEquals(ColumnType.INT, argumentTypes.getQuick(0));
                    Assert.assertEquals(ColumnType.STRING, argumentTypes.getQuick(1));
                    Assert.assertEquals(ColumnType.encodeArrayType(ColumnType.DOUBLE, 1), argumentTypes.getQuick(2));
                }
            } finally {
                sqlExecutionContext.setQueryEngine(previous);
                factories.put(name, original);
            }

            // A runtime-constant cursor factory that does not declare isArgumentIgnoring() must reject input columns.
            final ObjList<FunctionFactoryDescriptor> nonIgnoring = new ObjList<>();
            nonIgnoring.add(new FunctionFactoryDescriptor(new FunctionFactory() {
                @Override
                public String getSignature() {
                    return name + "(V)";
                }

                @Override
                public boolean isCursor() {
                    return true;
                }

                @Override
                public boolean isRuntimeConstant() {
                    return true;
                }

                @Override
                public Function newInstance(
                        int position,
                        ObjList<Function> args,
                        IntList argPositions,
                        CairoConfiguration configuration,
                        SqlExecutionContext executionContext
                ) throws SqlException {
                    Misc.freeObjList(args);
                    return original.getQuick(0).getFactory().newInstance(
                            position, new ObjList<>(), new IntList(), configuration, executionContext
                    );
                }
            }));
            factories.put(name, nonIgnoring);
            try {
                assertError(
                        "SELECT x, (information_schema._pg_expandarray(x)).n AS n FROM t",
                        "x)).n",
                        "constant expected"
                );
            } finally {
                factories.put(name, original);
            }
        });
    }

    @Test
    public void testSequenceEmptyAndSeededSources() throws Exception {
        assertMemoryLeak(() -> {
            assertFunctionSource("SELECT x FROM long_sequence(0)", "x\n", 1);
            assertFunctionSource("SELECT x FROM long_sequence(-2)", "x\n", 1);
            assertFunctionSource("SELECT x FROM long_sequence(3,10,20)", "x\n1\n2\n3\n", 1);
        });
    }

    @Test
    public void testSequenceProjectionFilterOrderAndLimit() throws Exception {
        assertMemoryLeak(() -> {
            assertFunctionSource("SELECT x+1 AS v FROM long_sequence(5) WHERE x>2 ORDER BY v DESC LIMIT 2", "v\n6\n5\n", 1);
            assertFunctionSource("SELECT q.x FROM (SELECT x FROM long_sequence(5) ORDER BY x DESC LIMIT 3) q ORDER BY q.x", "x\n3\n4\n5\n", 1);
        });
    }

    @Test
    public void testSequenceSeedsReadAsTheCountDoes() throws Exception {
        // a constant seed reads when the call binds, as a constant count does, and a bind variable seed once per execution
        assertMemoryLeak(() -> {
            assertInconvertibleConstantArgument("SELECT * FROM long_sequence(2, 1, 'a')");
            assertInconvertibleConstantArgument("SELECT * FROM long_sequence(2, 'a', 1)");
            assertInconvertibleConstantArgument("SELECT * FROM long_sequence('a', 1, 2)");
            bindVariableService.clear();
            bindVariableService.setLong(0, 1);
            bindVariableService.setLong(1, 2);
            // seeded draws repeat per open, not per toTop(), so each execution prints in one pass
            try (RecordCursorFactory factory = select("SELECT rnd_long() r FROM long_sequence(2, $1, $2)")) {
                TestUtils.assertEquals(seededLongs(1, 2), printFactory(factory));
                bindVariableService.setLong(0, 3);
                bindVariableService.setLong(1, 4);
                TestUtils.assertEquals(seededLongs(3, 4), printFactory(factory));
            }
        });
    }

    @Test
    public void testSequenceSeedValuesReadAlikeAsConstantsAndBindVariables() throws Exception {
        // a NULL seed seeds the draws as the LONG NULL sentinel, and negative and zero seeds as themselves
        assertMemoryLeak(() -> {
            final String[][] constants = {{"NULL", "2"}, {"-1", "-5"}, {"0", "0"}, {"0", "-9_223_372_036_854_775_807"}};
            final long[][] seeds = {{Numbers.LONG_NULL, 2}, {-1, -5}, {0, 0}, {0, Numbers.LONG_NULL + 1}};
            final String[] plans = {"null seedHi: 2", "-1 seedHi: -5", "0 seedHi: 0", "0 seedHi: -9223372036854775807"};
            bindVariableService.clear();
            bindVariableService.setLong(0, 0);
            bindVariableService.setLong(1, 0);
            try (RecordCursorFactory bound = select("SELECT rnd_long() r FROM long_sequence(2, $1, $2)")) {
                for (int i = 0; i < seeds.length; i++) {
                    final String expected = seededLongs(seeds[i][0], seeds[i][1]);
                    final String sql = "SELECT rnd_long() r FROM long_sequence(2, " + constants[i][0] + ", " + constants[i][1] + ")";
                    try (RecordCursorFactory constant = select(sql)) {
                        TestUtils.assertEquals(sql, expected, printFactory(constant));
                    }
                    bindVariableService.setLong(0, seeds[i][0]);
                    bindVariableService.setLong(1, seeds[i][1]);
                    TestUtils.assertEquals(sql, expected, printFactory(bound));
                    assertQuery("SELECT * FROM long_sequence(2, " + constants[i][0] + ", " + constants[i][1] + ")")
                            .noLeakCheck()
                            .withBatchPlan("""
                                    ------------------------------------------------
                                    | Id | Operation     | Table         | Workers |
                                    ------------------------------------------------
                                    |  0 | Function Scan | long_sequence |       1 |
                                    ------------------------------------------------
                                    
                                      0 - count: 2
                                          seed: %s, %s
                                    """.formatted(constants[i][0], constants[i][1]))
                            .assertsPlan("long_sequence count: 2 seedLo: " + plans[i] + "\n");
                }
            }
            assertQuery("SELECT * FROM long_sequence(2, $1, $2)")
                    .noLeakCheck()
                    .withBatchPlan("""
                            ------------------------------------------------
                            | Id | Operation     | Table         | Workers |
                            ------------------------------------------------
                            |  0 | Function Scan | long_sequence |       1 |
                            ------------------------------------------------
                            
                              0 - count: 2
                                  seed: $1, $2
                            """)
                    .assertsPlan("long_sequence count: 2 seedLo: $0::long seedHi: $1::long\n");
        });
    }

    @Test
    public void testSourceArgumentBindVariablesReadPerExecution() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, x LONG) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO t VALUES ('2024-01-01', 1), ('2024-01-02', 2)");
            execute("CREATE TABLE z (k LONG)");
            execute("INSERT INTO z VALUES (1)");
            bindVariableService.clear();
            bindVariableService.setLong(0, 3);
            try (RecordCursorFactory factory = select("SELECT x FROM long_sequence($1)")) {
                assertRowsOnly(factory, "x\n1\n2\n3\n");
                bindVariableService.setLong(0, 1);
                assertRowsOnly(factory, "x\n1\n");
                bindVariableService.setLong(0, Numbers.LONG_NULL);
                assertRowsOnly(factory, "x\n");
            }
            bindVariableService.clear();
            bindVariableService.setTimestamp("lo", 1_704_067_200_000_000L);
            bindVariableService.setTimestamp("hi", 1_704_153_600_000_000L);
            try (RecordCursorFactory factory = select("SELECT * FROM generate_series(:lo, :hi, '12h')")) {
                assertRowsOnly(factory, """
                        generate_series
                        2024-01-01T00:00:00.000000Z
                        2024-01-01T12:00:00.000000Z
                        2024-01-02T00:00:00.000000Z
                        """);
                bindVariableService.setTimestamp("lo", 1_704_110_400_000_000L);
                assertRowsOnly(factory, """
                        generate_series
                        2024-01-01T12:00:00.000000Z
                        2024-01-02T00:00:00.000000Z
                        """);
            }
            // decorrelation copies the source, and code generation instantiates the copy from the bound call
            bindVariableService.clear();
            bindVariableService.setLong(0, 2);
            try (RecordCursorFactory factory = select("SELECT s.x, l.c FROM long_sequence($1) s CROSS JOIN z"
                    + " JOIN LATERAL (SELECT count() c FROM t WHERE t.x = s.x AND t.x >= z.k) l")) {
                assertRowsOnly(factory, "x\tc\n1\t1\n2\t1\n");
                bindVariableService.setLong(0, 1);
                assertRowsOnly(factory, "x\tc\n1\t1\n");
            }
        });
    }

    @Test
    public void testSourceArgumentErrors() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, x LONG) TIMESTAMP(ts) PARTITION BY DAY");
            assertError("SELECT * FROM long_sequence()", "long_sequence", "invalid arguments");
            assertError("SELECT * FROM long_sequence(2, 3)", "long_sequence", "invalid arguments");
            assertError("SELECT * FROM long_sequence(true)", "long_sequence", "invalid arguments");
            assertError("SELECT * FROM long_sequence(1.5)", "long_sequence", "argument type DOUBLE is not supported");
            assertError("SELECT * FROM long_sequence((SELECT 3))", "SELECT 3", "constant expected");
            assertError("SELECT * FROM long_sequence(rnd_long(1, 3, 0))", "rnd_long", "constant expected");
            assertError("SELECT * FROM long_sequence(count())", "count", "Aggregate function cannot be passed as an argument");
            assertError("SELECT * FROM long_sequence(row_number() OVER ())", "row_number",
                    "window function called in non-window context, make sure to add OVER clause");
            assertError("SELECT * FROM count()", "count", "function must return CURSOR");
            assertError("SELECT * FROM sum(1)", "sum", "function must return CURSOR");
            assertError("SELECT * FROM now()", "now", "function must return CURSOR");
            assertError("SELECT * FROM length('hello')", "length", "function must return CURSOR");
            assertError("SELECT * FROM row_number()", "row_number",
                    "window function called in non-window context, make sure to add OVER clause");
            assertError("SELECT * FROM nope_fn(1)", "nope_fn", "unknown function name: nope_fn(INT)");
            assertError("SELECT * FROM generate_series('2024-01-01', '2024-01-02', '1x')", "'1x'", "invalid period [period=1x]");
            assertError("SELECT * FROM generate_series('nope', '2024-01-02', '6h')", "'nope'", "Invalid date [str=nope]");
            assertError("SELECT * FROM generate_series('2024-01-01', 'nope', '6h')", "'nope'", "Invalid date [str=nope]");
            assertError("SELECT * FROM generate_series(NULL, '2024-01-02', '6h')", "NULL",
                    "start argument must be a non-null constant or bind variable constant");
            assertError("SELECT * FROM generate_series('2024-01-01', NULL, '6h')", "NULL",
                    "end argument must be a non-null constant or bind variable constant");
            assertError("SELECT * FROM generate_series(1, 3, 0)", "0", "step cannot be zero");
            assertError("SELECT * FROM table_columns(NULL)", "NULL", "table name cannot be NULL");
            assertError("SELECT * FROM table_columns(1)", "1",
                    "argument type mismatch for function `table_columns` at #1 expected: STRING, actual: INT");
            assertError("SELECT * FROM table_columns('nope')", "'nope'", "table does not exist [table=nope]");
            // no column is in scope of a FROM clause call, whatever table the name belongs to; a column of an
            // enclosing LATERAL scope exists, but the call needs a constant
            assertError("SELECT * FROM long_sequence(x)", "x)", "Invalid column: x");
            assertError("SELECT * FROM generate_series(ts, '2024-01-02', '6h')", "ts", "Invalid column: ts");
            assertError("SELECT * FROM t JOIN LATERAL (SELECT * FROM long_sequence(t.x)) l", "t.x)", "constant expected");
            assertError("SELECT * FROM t JOIN LATERAL (SELECT * FROM long_sequence(x)) l", "x)", "constant expected");
            assertError("SELECT * FROM t JOIN LATERAL (SELECT * FROM long_sequence(t.nosuch)) l", "t.nosuch", "Invalid column: t.nosuch");
            assertQuery("SELECT x FROM long_sequence(2)").noLeakCheck().expectSize().returns("x\n1\n2\n");
        });
    }

    @Test
    public void testSourceArgumentsBindAsInSelectList() throws Exception {
        assertMemoryLeak(() -> {
            assertSequenceLength("1 + 2", 3);
            assertSequenceLength("'3'", 3);
            assertSequenceLength("NULL", 0);
            assertSequenceLength("2::INT", 2);
            assertSequenceLength("'2024'::TIMESTAMP - '2024'::TIMESTAMP + 2", 2);
            assertSequenceLength("datediff('d', '2024-01-01', '2024-01-04')", 3);
            assertSequenceLength("datediff('d', '2024-01-01'::DATE, '2024-01-04')", 3);
            assertSequenceLength("day('2024-01-03')", 3);
            assertSequenceLength("length('abc')", 3);
            assertSequenceLength("CASE WHEN '2024-01-01'::TIMESTAMP < '2024-01-01T00:00:00.0000001' THEN 1 ELSE 2 END", 1);
            assertSequenceLength("CASE WHEN '2024-01-01'::TIMESTAMP >= '2024-01-01T00:00:00.0000001' THEN 1 ELSE 2 END", 2);
            assertSequenceLength("CASE WHEN '2024-01-01'::TIMESTAMP = '2024-01-01T00:00:00.0000001' THEN 1 ELSE 2 END", 2);
            assertSequenceLength("CASE WHEN '2024-01-01'::DATE < '2024-01-01T00:00:00.0001' THEN 1 ELSE 2 END", 1);
            assertSequenceLength("CASE WHEN '2024-01-01'::DATE >= '2024-01-01T00:00:00.0001' THEN 1 ELSE 2 END", 2);
            assertSequenceLength("CASE WHEN '2024-01-01'::TIMESTAMP IN '2024-01' THEN 1 ELSE 2 END", 1);
            assertSequenceLength("CASE WHEN '2024-01-01'::TIMESTAMP IN '2024-02' THEN 1 ELSE 2 END", 2);
            assertSequenceLength("CASE WHEN '2024-01-01'::TIMESTAMP IN ('2024-01-01T00:00:00.0000001') THEN 1 ELSE 2 END", 2);
            assertSequenceLength("CASE WHEN '2024-01-01'::TIMESTAMP BETWEEN '2024-01-01T00:00:00.0000001' AND '2025' THEN 1 ELSE 2 END", 2);
            assertSequenceLength("CASE WHEN '2024-01-01'::SYMBOL = '2024-01-01'::TIMESTAMP THEN 1 ELSE 2 END", 1);
        });
    }

    @Test
    public void testSourceTemporalTextArgumentErrorsMatchSelectList() throws Exception {
        assertMemoryLeak(() -> {
            assertErrorAsInSelectList("CASE WHEN 'nope'::SYMBOL = '2024-01-01'::TIMESTAMP THEN 1 ELSE 2 END", "::SYMBOL", "Invalid date [str=nope]");
            assertErrorAsInSelectList("CASE WHEN now() = 'nope' THEN 1 ELSE 2 END", "'nope'", "invalid timestamp");
            assertErrorAsInSelectList("CASE WHEN now() > 'nope' THEN 1 ELSE 2 END", "'nope'", "Invalid date [str='nope']");
            assertErrorAsInSelectList("CASE WHEN '2024-01-01'::TIMESTAMP < 'nope' THEN 1 ELSE 2 END", "'nope'", "Invalid date [str='nope']");
            assertErrorAsInSelectList("CASE WHEN now() BETWEEN 'nope' AND '2024' THEN 1 ELSE 2 END", "'nope'", "Invalid date");
            assertErrorAsInSelectList("CASE WHEN now() IN ('2024-01-01', 'nope') THEN 1 ELSE 2 END", "'nope'", "Invalid date: nope");
            assertErrorAsInSelectList("CASE WHEN '2024-01-01'::TIMESTAMP = '2024-01-01;1d' THEN 1 ELSE 2 END", "'2024-01-01;1d'",
                    "not a timestamp, use IN keyword with intervals");
            assertErrorAsInSelectList("datediff('d', 'nope', '2024-01-04')", "'nope'", "Invalid date [str=nope]");
            assertErrorAsInSelectList("day('nope')", "'nope'", "Invalid date [str=nope]");
        });
    }

    @Test
    public void testSourceTemporalTextArgumentsReadAsTimestamps() throws Exception {
        assertMemoryLeak(() -> {
            final String series = """
                    generate_series
                    2024-01-01T00:00:00.000000Z
                    2024-01-01T12:00:00.000000Z
                    2024-01-02T00:00:00.000000Z
                    """;
            assertQuery("SELECT * FROM generate_series('2024-01-01', '2024-01-02', '12h')")
                    .noLeakCheck().expectSize().timestamp("generate_series").returns(series);
            assertQuery("SELECT * FROM generate_series('2024-01-02', '2024-01-01', '12h')")
                    .noLeakCheck().expectSize().timestamp("generate_series").returns(series);
            assertQuery("SELECT * FROM generate_series('2024-01-01'::DATE, '2024-01-02'::DATE, '12h')")
                    .noLeakCheck().expectSize().timestamp("generate_series").returns(series);
            assertQuery("SELECT * FROM generate_series(dateadd('d', -1, '2024-01-02'), '2024-01-02', '12h')")
                    .noLeakCheck().expectSize().timestamp("generate_series").returns(series);
            assertQuery("SELECT * FROM generate_series('2024-01-01', '2024-01-02', '-12h')")
                    .noLeakCheck().expectSize().timestampDesc("generate_series").returns("""
                            generate_series
                            2024-01-02T00:00:00.000000Z
                            2024-01-01T12:00:00.000000Z
                            2024-01-01T00:00:00.000000Z
                            """);
            assertQuery("SELECT * FROM generate_series(1, '3')").noLeakCheck().expectSize().returns("generate_series\n1\n2\n3\n");
        });
    }

    @Test
    public void testSourcesInJoinsSubqueriesAndCtes() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, x LONG) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO t VALUES ('2024-01-01', 1), ('2024-01-02', 2)");
            execute("CREATE TABLE z (k LONG)");
            execute("INSERT INTO z VALUES (1)");
            assertQuery("WITH s AS (SELECT x FROM long_sequence(3)) SELECT a.x, b.x FROM s a JOIN s b ON a.x = b.x")
                    .noLeakCheck().noRandomAccess().returns("x\tx1\n1\t1\n2\t2\n3\t3\n");
            assertQuery("SELECT * FROM long_sequence(3) a LEFT JOIN long_sequence(2) b ON a.x = b.x")
                    .noLeakCheck().noRandomAccess().returns("x\tx1\n1\t1\n2\t2\n3\tnull\n");
            assertQuery("SELECT * FROM (SELECT x FROM long_sequence(4) WHERE x > 1) WHERE x < 4")
                    .noLeakCheck().returns("x\n2\n3\n");
            assertQuery("SELECT * FROM long_sequence(3) EXCEPT SELECT * FROM long_sequence(2)")
                    .noLeakCheck().returns("x\n3\n");
            assertQuery("SELECT * FROM generate_series('2024-01-01', '2024-01-01T02', '1h') a"
                    + " ASOF JOIN generate_series('2024-01-01', '2024-01-01T02', '30m') b")
                    .noLeakCheck().noRandomAccess().expectSize().timestamp("generate_series").returns("""
                            generate_series\tgenerate_series1
                            2024-01-01T00:00:00.000000Z\t2024-01-01T00:00:00.000000Z
                            2024-01-01T01:00:00.000000Z\t2024-01-01T01:00:00.000000Z
                            2024-01-01T02:00:00.000000Z\t2024-01-01T02:00:00.000000Z
                            """);
            assertQuery("SELECT count() FROM generate_series('2024-01-01', '2024-01-01T05', '1h') SAMPLE BY 2h")
                    .noLeakCheck().expectSize().returns("count\n2\n2\n2\n");
            assertQuery("SELECT s.generate_series, l.c FROM generate_series('2024-01-01', '2024-01-02', '1d') s CROSS JOIN z"
                    + " JOIN LATERAL (SELECT count() c FROM t WHERE t.ts = s.generate_series AND t.x >= z.k) l")
                    .noLeakCheck().noRandomAccess().timestamp("generate_series").returns("""
                            generate_series\tc
                            2024-01-01T00:00:00.000000Z\t1
                            2024-01-02T00:00:00.000000Z\t1
                            """);
        });
    }

    @Test
    public void testSubquerySourceArgumentsReportConstantExpected() throws Exception {
        assertMemoryLeak(() -> {
            try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                try {
                    compiler.compile("SELECT x FROM long_sequence((SELECT 3))", sqlExecutionContext);
                    Assert.fail("expected unsupported source argument");
                } catch (SqlException e) {
                    TestUtils.assertContains(e.getFlyweightMessage(), "constant expected");
                }
                try (RecordCursorFactory factory = compiler.compile("SELECT x FROM long_sequence(2)", sqlExecutionContext).getRecordCursorFactory()) {
                    assertRowsOnly(factory, "x\n1\n2\n");
                }
            }
        });
    }

    private void assertFunctionSource(String sql, String expected, int expectedSourceColumnCount) throws Exception {
        try (
                SqlCompilerImpl compiler = new SqlCompilerImpl(engine);
                RecordCursorFactory factory = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory()
        ) {
            LogicalPlan source = compiler.getPlanForTesting();
            while (source.inputCount() > 0) {
                source = source.inputAt(0);
            }
            Assert.assertTrue(source instanceof FunctionSourcePlan);
            Assert.assertEquals(expectedSourceColumnCount, source.getOutput().getColumnCount());
            assertRowsOnly(factory, expected);
        }
    }

    private void assertSequenceLength(String argument, int length) throws Exception {
        final StringBuilder expected = new StringBuilder("x\n");
        for (int i = 1; i <= length; i++) {
            expected.append(i).append('\n');
        }
        assertQuery("SELECT x FROM long_sequence(" + argument + ")").noLeakCheck().expectSize().returns(expected);
    }

    private static void assertError(String sql, String offending, String message) {
        final SqlException e = Assert.assertThrows(sql, SqlException.class, () -> {
            try (RecordCursorFactory factory = select(sql); RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                cursor.hasNext();
            }
        });
        Assert.assertEquals(sql, sql.indexOf(offending), e.getPosition());
        TestUtils.assertEquals(message, e.getFlyweightMessage());
    }

    private static void assertErrorAsInSelectList(String argument, String offending, String message) {
        assertError("SELECT * FROM long_sequence(" + argument + ")", offending, message);
        assertError("SELECT " + argument, offending, message);
    }

    private static void assertInconvertibleConstantArgument(String sql) {
        final ImplicitCastException e = Assert.assertThrows(sql, ImplicitCastException.class, () -> select(sql).close());
        TestUtils.assertEquals("inconvertible value: a [CHAR -> LONG]", e.getFlyweightMessage());
    }

    private static void assertSourceEmpty(String sql, boolean isEmpty) throws SqlException {
        try (
                SqlCompilerImpl compiler = new SqlCompilerImpl(engine);
                RecordCursorFactory ignored = compiler.compile(sql, sqlExecutionContext).getRecordCursorFactory()
        ) {
            LogicalPlan source = compiler.getPlanForTesting();
            while (source.inputCount() > 0) {
                source = source.inputAt(0);
            }
            Assert.assertEquals(sql, isEmpty, ((FunctionSourcePlan) source).isEmpty());
        }
    }

    private static void registerSource(Function result) throws SqlException {
        final ObjList<FunctionFactoryDescriptor> descriptors = new ObjList<>();
        descriptors.add(new FunctionFactoryDescriptor(new CursorFunctionFactory() {
            @Override
            public String getSignature() {
                return "lp_fn_source()";
            }

            @Override
            public Function newInstance(int position, ObjList<Function> args, IntList argPositions,
                                        CairoConfiguration configuration, SqlExecutionContext executionContext) {
                return result;
            }
        }));
        engine.getFunctionFactoryCache().getFactories().put("lp_fn_source", descriptors);
    }

    private static String seededLongs(long seedLo, long seedHi) {
        final Rnd rnd = new Rnd(seedLo, seedHi);
        return "r\n" + rnd.nextLong() + "\n" + rnd.nextLong() + "\n";
    }

    private static void unregisterSource() {
        engine.getFunctionFactoryCache().getFactories().remove("lp_fn_source");
    }
}
