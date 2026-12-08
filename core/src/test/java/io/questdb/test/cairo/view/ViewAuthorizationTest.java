/*******************************************************************************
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

package io.questdb.test.cairo.view;

import io.questdb.PropertyKey;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.security.AllowAllSecurityContext;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.view.ViewDefinition;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.std.Chars;
import io.questdb.std.LowerCaseCharSequenceHashSet;
import io.questdb.std.ObjList;
import io.questdb.test.cairo.security.NoSystemAdminSecurityContext;
import io.questdb.test.tools.TableFunctionTestUtils;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.NotNull;
import org.junit.Test;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

/**
 * Pins the view-as-security-boundary contract on three paths:
 * <ul>
 * <li>CREATE VIEW records a {@code SELECT *} projection as a {@code "*"} wildcard entry in the
 * view's persisted dependency map (collected from the raw, pre-optimisation model - optimise()
 * expands the wildcard into the concrete column list). The wildcard is what keeps the view
 * covering columns added to the base table after the view was created: a caller holding SELECT
 * on the view but not on the base table can still read the new column through the view.</li>
 * <li>ALTER VIEW propagates an authorization failure from
 * {@link io.questdb.cairo.SecurityContext#authorizeAlterView} as a {@link CairoException} that
 * keeps {@link CairoException#isAuthorizationError()}, so the caller reports it as forbidden.
 * The retry loop's CairoException catch rewraps only genuine compile errors as
 * {@link SqlException}.</li>
 * <li>A source that checks the reader as its cursor opens, such as {@code reader_pool()}, checks
 * every reader of a view over it. The view statements open no cursor of their SELECT, so the
 * check runs at each read of the view rather than when the view is recorded.</li>
 * </ul>
 * The default {@link AllowAllSecurityContext} grants everything, so each contract is exercised
 * with a narrow deny-one-permission context.
 */
public class ViewAuthorizationTest extends AbstractViewTest {

    @Test
    public void testAlterViewAuthorizationErrorKeepsIdentity() throws Exception {
        assertMemoryLeak(() -> {
            createTable(TABLE1);
            createView(VIEW1, "SELECT ts, k, v FROM " + TABLE1, TABLE1);
            final String sqlBefore = getView1DefinitionSql();

            try (SqlExecutionContext denyContext = denyAlterViewContext()) {
                try {
                    execute("ALTER VIEW " + VIEW1 + " AS (SELECT ts, v FROM " + TABLE1 + ")", denyContext);
                    fail("expected ALTER VIEW to be denied");
                } catch (SqlException e) {
                    fail("authorization error was downgraded to SqlException: " + e.getFlyweightMessage());
                } catch (CairoException e) {
                    assertTrue("expected the CairoException to keep isAuthorizationError()", e.isAuthorizationError());
                    TestUtils.assertContains(e.getFlyweightMessage(), "permission denied [view=" + VIEW1 + ']');
                }
            }

            // the denial happened before the definition was replaced
            assertEquals(sqlBefore, getView1DefinitionSql());
        });
    }

    @Test
    public void testLegacyPlannerReadsTableOnTheAuthorityOfTheView() throws Exception {
        setProperty(PropertyKey.CAIRO_SQL_LEGACY_PLANNER_ENABLED, "true");
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, k SYMBOL INDEX, s SYMBOL, i INT, v DOUBLE) TIMESTAMP(ts) PARTITION BY DAY");
            execute("""
                    INSERT INTO t VALUES
                    ('1970-01-01T00:00:00', 'k1', 's1', 1, 1.0),
                    ('1970-01-01T01:00:00', 'k2', 's2', 2, 2.0),
                    ('1970-01-01T02:00:00', 'k1', 's1', 1, 3.0),
                    ('1970-01-02T00:00:00', 'k2', 's1', 2, 4.0)
                    """);
            execute("CREATE TABLE d (ts TIMESTAMP, p SYMBOL INDEX TYPE POSTING) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO d VALUES ('1970-01-01T00:00:00', 'p1'), ('1970-01-01T01:00:00', 'p2'), ('1970-01-02T00:00:00', 'p1')");
            final String[][] views = {
                    {
                            "SELECT * FROM t WHERE ts IN '1970-01-01' LATEST ON ts PARTITION BY s",
                            """
                            ts\tk\ts\ti\tv
                            1970-01-01T01:00:00.000000Z\tk2\ts2\t2\t2.0
                            1970-01-01T02:00:00.000000Z\tk1\ts1\t1\t3.0
                            """
                    },
                    {
                            "SELECT * FROM t LATEST ON ts PARTITION BY k",
                            """
                            ts\tk\ts\ti\tv
                            1970-01-01T02:00:00.000000Z\tk1\ts1\t1\t3.0
                            1970-01-02T00:00:00.000000Z\tk2\ts1\t2\t4.0
                            """
                    },
                    {
                            "SELECT * FROM t LATEST ON ts PARTITION BY s, k",
                            """
                            ts\tk\ts\ti\tv
                            1970-01-01T01:00:00.000000Z\tk2\ts2\t2\t2.0
                            1970-01-01T02:00:00.000000Z\tk1\ts1\t1\t3.0
                            1970-01-02T00:00:00.000000Z\tk2\ts1\t2\t4.0
                            """
                    },
                    {
                            "SELECT * FROM t LATEST ON ts PARTITION BY i",
                            """
                            ts\tk\ts\ti\tv
                            1970-01-01T02:00:00.000000Z\tk1\ts1\t1\t3.0
                            1970-01-02T00:00:00.000000Z\tk2\ts1\t2\t4.0
                            """
                    },
                    {
                            "SELECT DISTINCT p FROM d",
                            """
                            p
                            p1
                            p2
                            """
                    },
                    {
                            "SELECT DISTINCT p FROM d WHERE ts IN '1970-01-02'",
                            """
                            p
                            p1
                            """
                    },
            };
            try (SqlExecutionContext denyContext = denyBaseTableSelectContext()) {
                for (int i = 0; i < views.length; i++) {
                    final String viewName = "v" + i;
                    execute("CREATE VIEW " + viewName + " AS (" + views[i][0] + ")");
                    drainViewQueue();
                    final String sql = "SELECT * FROM " + viewName + " ORDER BY 1";
                    final String timestamp = views[i][1].startsWith("ts\t") ? "ts" : null;
                    assertQuery(sql).timestamp(timestamp).expectSize().noLeakCheck().returns(views[i][1]);
                    assertQuery(sql).timestamp(timestamp).expectSize().withContext(denyContext).noLeakCheck().returns(views[i][1]);
                    assertQuery("SELECT * FROM (" + views[i][0] + ") ORDER BY 1")
                            .withContext(denyContext)
                            .noLeakCheck()
                            .failsWith("permission denied [table=");
                }
            }
        });
    }

    @Test
    public void testReadOfViewReplacedByTableAsTheReadOpensReportsTheView() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE w (b INT)");
            execute("INSERT INTO w VALUES (1)");
            createTableWithRows("x");
            execute("CREATE VIEW v AS (SELECT a FROM x)");
            drainWalAndViewQueues();
            final ReplacingSecurityContext securityContext = new ReplacingSecurityContext("w", "DROP VIEW v", "CREATE TABLE v (a INT)");
            final String sql = "SELECT * FROM w CROSS JOIN v";
            try (
                    SqlExecutionContext context = new SqlExecutionContextImpl(engine, 1).with(securityContext);
                    RecordCursorFactory factory = engine.select(sql, context)
            ) {
                securityContext.arm();
                try (RecordCursor ignore = factory.getCursor(context)) {
                    fail("expected the read of v to find no view of the name");
                } catch (SqlException e) {
                    assertEquals(sql.indexOf(" v") + 1, e.getPosition());
                    TestUtils.assertEquals("view does not exist [view=v]", e.getFlyweightMessage());
                }
                assertTrue(securityContext.isRun());
            }
            assertQuery(sql).noRandomAccess().noLeakCheck().returns("b\ta\n");
        });
    }

    @Test
    public void testSelectStarViewCoversColumnAddedAfterCreation() throws Exception {
        assertMemoryLeak(() -> {
            createTable(TABLE1);
            createView(VIEW1, "select * from " + TABLE1, TABLE1);

            final ViewDefinition viewDefinition = getViewDefinition(VIEW1);
            assertNotNull(viewDefinition);
            final LowerCaseCharSequenceHashSet depCols = viewDefinition.getDependencies().get(TABLE1);
            assertNotNull(depCols);
            assertTrue("SELECT * view must record the \"*\" wildcard dependency, got: " + depCols, depCols.contains("*"));

            execute("ALTER TABLE " + TABLE1 + " ADD COLUMN w INT");
            drainWalQueue();

            // The view's wildcard covers the column added after view creation, so a caller holding
            // SELECT on the view but not on the base table reads the new column through the view.
            try (SqlExecutionContext denyContext = denyBaseTableSelectContext()) {
                assertEquals(9, readViewRowCount(denyContext));
            }
        });
    }

    @Test
    public void testViewAuthorizesSelectListCursorColumnReference() throws Exception {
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
                final String viewSql = "SELECT x, (information_schema._pg_expandarray(secret)).n AS n FROM t";
                execute("CREATE VIEW v_ok AS SELECT x FROM t", denySecret);
                drainWalAndViewQueues();
                assertDenied("CREATE VIEW v_secret AS (" + viewSql + ")", denySecret, denial);
                assertDenied("ALTER VIEW v_ok AS (" + viewSql + ")", denySecret, denial);
                assertDenied("CREATE OR REPLACE VIEW v_ok AS (" + viewSql + ")", denySecret, denial);
                assertNull(engine.getTableTokenIfExists("v_secret"));
            }

            execute("CREATE VIEW v_secret AS SELECT x, (information_schema._pg_expandarray(secret)).n AS n FROM t");
            drainWalAndViewQueues();
            final ViewDefinition viewDefinition = getViewDefinition("v_secret");
            assertNotNull(viewDefinition);
            final LowerCaseCharSequenceHashSet depCols = viewDefinition.getDependencies().get("t");
            assertNotNull(depCols);
            assertTrue("view must record projected column dependency, got: " + depCols, depCols.contains("x"));
            try (
                    SqlExecutionContext denyTable = new SqlExecutionContextImpl(engine, 1)
                            .with(new DenyTableSelectSecurityContext("t"), bindVariableService, null, -1, null)
            ) {
                assertQuery("SELECT * FROM v_secret")
                        .withContext(denyTable).noLeakCheck().noRandomAccess().returns("x\tn\n");
            }
        });
    }

    @Test
    public void testViewStatementsCheckReadsOfTableFunctionArgumentSubqueries() throws Exception {
        assertMemoryLeak(() -> {
            createTableWithRows("x");
            execute("CREATE TABLE lt (ts TIMESTAMP, a INT) TIMESTAMP(ts) PARTITION BY DAY WAL");
            TableFunctionTestUtils.registerPassCursor(engine);
            try (
                    SqlExecutionContext context = new SqlExecutionContextImpl(engine, 1)
                            .with(new DenyTableSelectSecurityContext("x"), bindVariableService, null, -1, null)
            ) {
                final String denial = "permission denied [table=x]";
                final String[] viewSqls = {
                        "SELECT a FROM pass_cursor((SELECT a + 1 a FROM x))",
                        "SELECT x FROM pass_cursor((SELECT x FROM long_sequence(2) WHERE x > (SELECT min(a) FROM x)))"
                };
                execute("CREATE VIEW v AS (SELECT x FROM long_sequence(1))", context);
                drainWalAndViewQueues();
                for (String viewSql : viewSqls) {
                    assertQuery(viewSql).withContext(context).noLeakCheck().failsWith(denial);
                    assertDenied("CREATE VIEW v2 AS (" + viewSql + ")", context, denial);
                    assertDenied("ALTER VIEW v AS (" + viewSql + ")", context, denial);
                    assertDenied("CREATE OR REPLACE VIEW v AS (" + viewSql + ")", context, denial);
                }
                assertDenied("""
                        CREATE LIVE VIEW lv FLUSH EVERY 1s START FROM NOW AS (
                            SELECT ts, a, sum(a) OVER (ORDER BY ts ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) s
                            FROM lt WHERE a IN (SELECT a FROM pass_cursor((SELECT a FROM x)))
                        )""", context, denial);
                drainWalAndViewQueues();
                assertNull(engine.getTableTokenIfExists("v2"));
                assertNull(engine.getTableTokenIfExists("lv"));
                assertEquals("SELECT x FROM long_sequence(1)", getViewDefinition("v").getViewSql());
                execute("CREATE VIEW v2 AS (" + viewSqls[1] + ")");
                drainWalAndViewQueues();
                assertQuery("SELECT * FROM v2")
                        .noLeakCheck()
                        .returns("""
                                x
                                2
                                """);
            } finally {
                TableFunctionTestUtils.unregister(engine, "pass_cursor");
            }
        });
    }

    @Test
    public void testViewStatementsCheckReadsOfPivotInSubqueries() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE data (cat VARCHAR, val INT)");
            execute("INSERT INTO data VALUES ('a', 1), ('b', 2)");
            execute("CREATE TABLE secret (s VARCHAR)");
            execute("INSERT INTO secret VALUES ('b')");
            try (
                    SqlExecutionContext context = new SqlExecutionContextImpl(engine, 1)
                            .with(new DenyTableSelectSecurityContext("secret"), bindVariableService, null, -1, null)
            ) {
                final String denial = "permission denied [table=secret]";
                final String[] viewSqls = {
                        "SELECT * FROM data PIVOT (sum(val) FOR cat IN (SELECT s FROM secret))",
                        "SELECT * FROM data PIVOT (sum(val) FOR cat IN (SELECT cat FROM data WHERE cat = 'a' OR false AND cat = (SELECT s FROM secret)))"
                };
                execute("CREATE VIEW v AS (SELECT cat FROM data)", context);
                drainWalAndViewQueues();
                for (String viewSql : viewSqls) {
                    assertDenied("CREATE VIEW v2 AS (" + viewSql + ")", context, denial);
                    assertDenied("ALTER VIEW v AS (" + viewSql + ")", context, denial);
                    assertDenied("CREATE OR REPLACE VIEW v AS (" + viewSql + ")", context, denial);
                }
                drainWalAndViewQueues();
                assertNull(engine.getTableTokenIfExists("v2"));
                assertEquals("SELECT cat FROM data", getViewDefinition("v").getViewSql());
                execute("CREATE VIEW v2 AS (" + viewSqls[1] + ")");
                drainWalAndViewQueues();
                assertQuery("SELECT * FROM v2")
                        .noLeakCheck()
                        .noRandomAccess()
                        .expectSize()
                        .returns("""
                                a
                                1
                                """);
            }
        });
    }

    @Test
    public void testViewOverAdminOnlySourceChecksEachReader() throws Exception {
        assertMemoryLeak(() -> {
            // reader_pool() lists the pooled readers to admins only, and checks the reader as its cursor opens. The
            // view statements open no cursor of their SELECT, so a principal that is no admin records a view over it,
            // and every read of the view checks the reader: the view lends no permission on what the source lists.
            try (
                    SqlExecutionContext context = new SqlExecutionContextImpl(engine, 1).with(new NoSystemAdminSecurityContext())
            ) {
                execute("CREATE VIEW v AS (SELECT * FROM reader_pool())", context);
                execute("ALTER VIEW v AS (SELECT table_name FROM reader_pool())", context);
                execute("CREATE OR REPLACE VIEW v AS (SELECT table_name, current_txn FROM reader_pool())", context);
                drainWalAndViewQueues();
                assertViewState("v");
                assertQuery("SELECT * FROM v").withContext(context).noLeakCheck().failsWith("system admin required");
            }
            assertQuery("SELECT count() FROM v WHERE table_name = 'no_such_table'")
                    .noLeakCheck()
                    .noRandomAccess()
                    .expectSize()
                    .returns("""
                            count
                            0
                            """);
        });
    }

    private static void assertDenied(String sql, SqlExecutionContext context, String message) throws Exception {
        try {
            execute(sql, context);
            fail("expected the statement to be denied: " + sql);
        } catch (CairoException e) {
            assertTrue(sql, e.isAuthorizationError());
            TestUtils.assertEquals(message, e.getFlyweightMessage());
        }
    }

    private static SqlExecutionContext denyAlterViewContext() {
        return new SqlExecutionContextImpl(engine, 1).with(
                new DenyAlterViewSecurityContext(),
                bindVariableService,
                null,
                -1,
                null
        );
    }

    private static long readViewRowCount(SqlExecutionContext context) throws SqlException {
        long count = 0;
        try (RecordCursorFactory factory = engine.select("SELECT * FROM " + VIEW1, context)) {
            try (RecordCursor cursor = factory.getCursor(context)) {
                while (cursor.hasNext()) {
                    count++;
                }
            }
        }
        return count;
    }

    // Runs the statements once, as the first read of the table after arm() asks for its columns.
    private static final class ReplacingSecurityContext extends AllowAllSecurityContext {
        private final String[] statements;
        private final String tableName;
        private boolean isArmed;
        private boolean isRun;

        private ReplacingSecurityContext(String tableName, String... statements) {
            this.tableName = tableName;
            this.statements = statements;
        }

        @Override
        public void authorizeSelect(TableToken tableToken, @NotNull ObjList<CharSequence> columnNames) {
            if (isArmed && tableName.equals(tableToken.getTableName())) {
                isArmed = false;
                try {
                    for (String statement : statements) {
                        execute(statement);
                    }
                } catch (SqlException e) {
                    throw new AssertionError(e);
                }
                isRun = true;
            }
        }

        private void arm() {
            isArmed = true;
        }

        private boolean isRun() {
            return isRun;
        }
    }

    /**
     * Grants everything except ALTER VIEW, denied with an authorization CairoException.
     */
    private static final class DenyAlterViewSecurityContext extends AllowAllSecurityContext {
        @Override
        public void authorizeAlterView(TableToken tableToken) {
            throw CairoException.authorization().put("permission denied [view=").put(tableToken.getTableName()).put(']');
        }
    }

    /**
     * Grants everything except SELECT on the table of the name, denied with an authorization CairoException.
     */
    private static final class DenyTableSelectSecurityContext extends AllowAllSecurityContext {
        private final String tableName;

        private DenyTableSelectSecurityContext(String tableName) {
            this.tableName = tableName;
        }

        @Override
        public void authorizeSelect(TableToken tableToken, @NotNull ObjList<CharSequence> columnNames) {
            if (tableName.equals(tableToken.getTableName())) {
                throw CairoException.authorization().put("permission denied [table=").put(tableName).put(']');
            }
        }
    }
}
