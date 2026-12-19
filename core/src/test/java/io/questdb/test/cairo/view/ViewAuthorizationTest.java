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
import static org.junit.Assert.assertFalse;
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
    public void testColumnAclEnforcedOnFoldedConjunctionsAndLateralLatestBy() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (ts TIMESTAMP, k SYMBOL, a INT, secret VARCHAR, outer_secret SYMBOL) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO t VALUES ('2024-01-01T00:00:00.000000Z', 'k1', 1, 's1', 'os1')");
            execute("CREATE TABLE s (ts TIMESTAMP, k SYMBOL, b INT, secret VARCHAR) TIMESTAMP(ts) PARTITION BY DAY");
            execute("INSERT INTO s VALUES ('2024-01-01T00:00:00.000000Z', 'k1', 2, 's2')");

            final AllowAllSecurityContext denySecret = new AllowAllSecurityContext() {
                @Override
                public void authorizeSelect(TableToken tableToken, @NotNull ObjList<CharSequence> columnNames) {
                    for (int i = 0, n = columnNames.size(); i < n; i++) {
                        final CharSequence name = columnNames.getQuick(i);
                        if (Chars.equalsIgnoreCase(name, "secret") || Chars.equalsIgnoreCase(name, "outer_secret")) {
                            throw CairoException.authorization()
                                    .put("permission denied [table=").put(tableToken.getTableName()).put(", column=").put(name).put(']');
                        }
                    }
                }
            };
            final String[] queries = {
                    "SELECT count_distinct(a + NULL) FROM t WHERE secret = 's1'",
                    "SELECT t.ts, h.offset, s.k FROM t HORIZON JOIN s ON (t.k = s.k AND t.k = s.secret AND s.b != NULL) LIST (0s) AS h",
                    "SELECT * FROM t WINDOW JOIN s ON (t.k = s.k) RANGE BETWEEN 1 SECOND PRECEDING AND CURRENT ROW WHERE t.secret = 's1' PIVOT (count(s.b) FOR t.ts IN ('2024-01-01T00:00:00.0000001Z'))",
                    "SELECT * FROM t HORIZON JOIN s s2 LIST (0s) AS h WHERE t.secret = 's1' PIVOT (count(s2.b) FOR t.ts IN ('2024-01-01T00:00:00.0000001Z'))",
                    "SELECT t.a, l.b FROM t CROSS JOIN LATERAL (SELECT s.b FROM s LATEST ON ts PARTITION BY outer_secret) l"
            };
            try (SqlExecutionContext ctx = new SqlExecutionContextImpl(engine, 1).with(denySecret)) {
                for (String sql : queries) {
                    try (
                            RecordCursorFactory factory = engine.select(sql, ctx);
                            RecordCursor ignored = factory.getCursor(ctx)
                    ) {
                        fail("expected authorization error for: " + sql);
                    } catch (CairoException e) {
                        assertTrue(sql, e.isAuthorizationError());
                        TestUtils.assertContains(e.getFlyweightMessage(), "secret");
                    }
                }
            }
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

    @Test
    public void testTableReadAuthorizerReentrancyPreservesOuterColumns() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (a INT, k INT, secret INT)");
            execute("INSERT INTO t VALUES (1, 10, 999)");
            execute("CREATE TABLE acl_sim (id INT)");
            execute("INSERT INTO acl_sim VALUES (42)");
            execute("CREATE VIEW v_acl AS (SELECT id FROM acl_sim)");
            execute("CREATE VIEW v_in AS (DECLARE OVERRIDABLE @c := 0 SELECT a, k, @c AS c FROM t)");
            execute("CREATE VIEW v_mid AS (SELECT a, k, c FROM v_in)");
            execute("CREATE VIEW v_top AS (SELECT a, c FROM v_mid)");
            drainWalAndViewQueues();

            // 1. Re-entrant SELECT inside authorizeSelect(ViewDefinition) must not clear the outer
            //    view read's column list and skip authorizeSelect(t, [secret]).
            final ReentrantAclSecurityContext viewAuthCtx = new ReentrantAclSecurityContext(
                    ReentrantAclSecurityContext.Hook.AUTHORIZE_VIEW,
                    "SELECT id FROM acl_sim",
                    false
            );
            try (SqlExecutionContext ctx = new SqlExecutionContextImpl(engine, 1).with(viewAuthCtx)) {
                assertQuery("DECLARE @c := secret SELECT * FROM v_in")
                        .withContext(ctx)
                        .noLeakCheck()
                        .failsWith("permission denied [table=t, column=secret]");
                assertTrue("re-entrant authorizeSelect(ViewDefinition) hook did not run", viewAuthCtx.hookRan);
            }

            // 2a. Re-entrant SELECT (reading another view) inside isSelectAuthorized(ViewDefinition)
            //     when denied must not clear outer columnNames or lentColumns, so secret stays denied.
            final ReentrantAclSecurityContext lenderDenyCtx = new ReentrantAclSecurityContext(
                    ReentrantAclSecurityContext.Hook.IS_LENDER_AUTHORIZED,
                    "SELECT id FROM v_acl",
                    false
            );
            try (SqlExecutionContext ctx = new SqlExecutionContextImpl(engine, 1).with(lenderDenyCtx)) {
                assertQuery("DECLARE @c := secret SELECT * FROM v_top")
                        .withContext(ctx)
                        .noLeakCheck()
                        .failsWith("permission denied [table=t, column=secret]");
            }

            // 2b. Re-entrant SELECT (reading another view) inside isSelectAuthorized(ViewDefinition)
            //     when granted must preserve outer lentColumns so v_mid still lends k to the read.
            final ReentrantAclSecurityContext lenderAllowCtx = new ReentrantAclSecurityContext(
                    ReentrantAclSecurityContext.Hook.IS_LENDER_AUTHORIZED,
                    "SELECT id FROM v_acl",
                    true
            );
            try (SqlExecutionContext ctx = new SqlExecutionContextImpl(engine, 1).with(lenderAllowCtx)) {
                assertQuery("DECLARE @c := k SELECT * FROM v_top")
                        .withContext(ctx)
                        .noLeakCheck()
                        .expectSize()
                        .returns("""
                                a\tc
                                1\t10
                                """);
                assertTrue("re-entrant isSelectAuthorized(ViewDefinition) hook did not run", lenderAllowCtx.hookRan);
            }

            // 3. Re-entrant SELECT inside authorizeSelect(TableToken, columnNames) must not clear
            //    the outer column-scoped read's columnNames before the outer check inspects them.
            final ReentrantAclSecurityContext tableAuthCtx = new ReentrantAclSecurityContext(
                    ReentrantAclSecurityContext.Hook.AUTHORIZE_TABLE_COLUMNS,
                    "SELECT id FROM acl_sim",
                    false
            );
            try (SqlExecutionContext ctx = new SqlExecutionContextImpl(engine, 1).with(tableAuthCtx)) {
                assertQuery("SELECT a FROM t")
                        .withContext(ctx)
                        .noLeakCheck()
                        .expectSize()
                        .returns("""
                                a
                                1
                                """);
                assertTrue("re-entrant authorizeSelect(TableToken, columnNames) hook did not run", tableAuthCtx.hookRan);
                assertEquals("[a]", tableAuthCtx.lastObservedTableColumns);
            }

            // Subsequent normal query still works cleanly with no leaked state.
            assertQuery("SELECT a, secret FROM t")
                    .noLeakCheck()
                    .expectSize()
                    .returns("""
                            a\tsecret
                            1\t999
                            """);
        });
    }

    @Test
    public void testWildcardViewWrappingDoesNotLaunderInnerViewPermissions() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (a INT, secret INT)");
            execute("INSERT INTO t VALUES (1, 999)");

            // Producer A1: inner view v1 declares OVERRIDABLE @c, v2 wraps v1, then admin widens v1 to SELECT *.
            execute("CREATE VIEW v1 AS (DECLARE OVERRIDABLE @c := 0 SELECT a, @c AS c FROM t)");
            execute("CREATE VIEW v2 AS (SELECT * FROM v1)");
            drainWalAndViewQueues();
            execute("ALTER VIEW v1 AS (DECLARE OVERRIDABLE @c := 0 SELECT *, @c AS c FROM t)");
            drainWalAndViewQueues();

            // Wrap v2 as a caller holding SELECT on v2 only (no SELECT on t or v1).
            try (SqlExecutionContext v2Only = allowViewsOnlyContext("v2", "v3_star", "v4_star", "v3_distinct", "v3_sub_distinct")) {
                execute("CREATE VIEW v3_star AS (SELECT * FROM v2)", v2Only);
                // Producer A4 (SELECT DISTINCT * over v2) and outer explicit projection over DISTINCT *.
                execute("CREATE VIEW v3_distinct AS (SELECT DISTINCT * FROM v2)", v2Only);
                execute("CREATE VIEW v3_sub_distinct AS (SELECT a FROM (SELECT DISTINCT * FROM v2))", v2Only);
                drainWalAndViewQueues();
                execute("CREATE VIEW v4_star AS (SELECT * FROM v3_star)", v2Only);
                drainWalAndViewQueues();
            }

            for (String viewName : new String[]{"v3_star", "v4_star", "v3_distinct", "v3_sub_distinct"}) {
                final LowerCaseCharSequenceHashSet deps = getViewDefinition(viewName).getDependencies().get("t");
                assertNotNull(viewName, deps);
                assertFalse(viewName + " must not persist unmarked '*': " + deps, deps.contains("*"));
                assertTrue(viewName + " must persist 'a': " + deps, deps.contains("a"));
                assertTrue(viewName + " must persist '?*': " + deps, deps.contains(ViewDefinition.OTHER_READ_WILDCARD));
            }

            try (SqlExecutionContext v3Only = allowViewsOnlyContext("v3_star", "v4_star", "v3_distinct", "v3_sub_distinct")) {
                // Non-overridden reads succeed on the authority of the outer view.
                assertQuery("SELECT * FROM v3_star")
                        .withContext(v3Only)
                        .noLeakCheck()
                        .expectSize()
                        .returns("""
                                a\tsecret\tc
                                1\t999\t0
                                """);
                // Overridden read of lent column 'a' alone succeeds.
                assertQuery("DECLARE @c := 1 SELECT a, c FROM v3_star")
                        .withContext(v3Only)
                        .noLeakCheck()
                        .expectSize()
                        .returns("""
                                a\tc
                                1\t1
                                """);
                // Overridden reads touching 'secret' must fail, just as they fail on v2.
                for (String viewName : new String[]{"v3_star", "v4_star", "v3_distinct", "v3_sub_distinct"}) {
                    assertQuery("DECLARE @c := 1 SELECT * FROM " + viewName)
                            .withContext(v3Only)
                            .noLeakCheck()
                            .failsWith("permission denied [table=t, column=secret]");
                }
            }

            // Producer A3b: admin narrows v1 back to SELECT a; overridden read of v3_star must still deny secret.
            execute("ALTER VIEW v1 AS (DECLARE OVERRIDABLE @c := 0 SELECT a, @c AS c FROM t)");
            drainWalAndViewQueues();
            try (SqlExecutionContext v3Only = allowViewsOnlyContext("v3_star")) {
                assertQuery("DECLARE @c := secret SELECT * FROM v3_star")
                        .withContext(v3Only)
                        .noLeakCheck()
                        .failsWith("permission denied [table=t, column=secret]");
            }

            // Producer A2 & A4 (outer explicit projection over wildcard inner view with OVERRIDABLE in v2).
            execute("CREATE VIEW a2_v1 AS (SELECT a FROM t)");
            execute("CREATE VIEW a2_v2 AS (DECLARE OVERRIDABLE @c := 0 SELECT *, @c AS c FROM a2_v1)");
            execute("CREATE VIEW a2_v2_dist AS (DECLARE OVERRIDABLE @c := 0 SELECT DISTINCT *, @c AS c FROM a2_v1)");
            drainWalAndViewQueues();
            execute("ALTER VIEW a2_v1 AS (SELECT * FROM t)");
            drainWalAndViewQueues();
            try (SqlExecutionContext ctx = allowViewsOnlyContext("a2_v2", "a2_v2_dist", "a2_v3_star", "a2_v3_proj")) {
                execute("CREATE VIEW a2_v3_star AS (SELECT * FROM a2_v2)", ctx);
                execute("CREATE VIEW a2_v3_proj AS (SELECT a FROM a2_v2_dist)", ctx);
                drainWalAndViewQueues();
                for (String viewName : new String[]{"a2_v3_star", "a2_v3_proj"}) {
                    final LowerCaseCharSequenceHashSet deps = getViewDefinition(viewName).getDependencies().get("t");
                    assertNotNull(viewName, deps);
                    assertFalse(viewName + " must not persist unmarked '*': " + deps, deps.contains("*"));
                    assertTrue(viewName + " must persist 'a': " + deps, deps.contains("a"));
                    assertTrue(viewName + " must persist '?*': " + deps, deps.contains(ViewDefinition.OTHER_READ_WILDCARD));
                }
                assertQuery("SELECT * FROM a2_v3_star")
                        .withContext(ctx)
                        .noLeakCheck()
                        .expectSize()
                        .returns("""
                                a\tsecret\tc
                                1\t999\t0
                                """);
                assertQuery("DECLARE @c := 1 SELECT * FROM a2_v3_star")
                        .withContext(ctx)
                        .noLeakCheck()
                        .failsWith("permission denied [table=t, column=secret]");
                assertQuery("DECLARE @c := 1 SELECT * FROM a2_v3_proj")
                        .withContext(ctx)
                        .noLeakCheck()
                        .failsWith("permission denied [table=t, column=secret]");
            }

            // Adding a column later is still covered by '?*' for non-overridden reads, while overridden reads deny it.
            execute("ALTER TABLE t ADD COLUMN extra INT");
            drainWalAndViewQueues();
            try (SqlExecutionContext ctx = allowViewsOnlyContext("a2_v3_star")) {
                assertQuery("SELECT * FROM a2_v3_star")
                        .withContext(ctx)
                        .noLeakCheck()
                        .expectSize()
                        .returns("""
                                a\tsecret\textra\tc
                                1\t999\tnull\t0
                                """);
                assertQuery("DECLARE @c := 1 SELECT * FROM a2_v3_star")
                        .withContext(ctx)
                        .noLeakCheck()
                        .failsWith("permission denied [table=t, column=secret]");
            }
        });
    }

    @Test
    public void testWildcardViewWrappingPreservesPersistedMarkedColumnsAndDirectScans() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE t (a INT, secret INT)");
            execute("INSERT INTO t VALUES (1, 999)");

            // Producer B1: inner view has persisted '?secret' (and plain 'a'), without '*' or '?*'.
            execute("CREATE VIEW b1_v1 AS (DECLARE OVERRIDABLE @c := 0 SELECT *, @c AS c FROM t)");
            drainWalAndViewQueues();
            final LowerCaseCharSequenceHashSet b1Deps = getViewDefinition("b1_v1").getDependencies().get("t");
            assertNotNull(b1Deps);
            b1Deps.clear();
            b1Deps.add("a");
            b1Deps.add(ViewDefinition.OTHER_READ_COLUMN_PREFIX + "secret");

            try (SqlExecutionContext ctx = allowViewsOnlyContext("b1_v1", "b1_v2_star")) {
                execute("CREATE VIEW b1_v2_star AS (SELECT * FROM b1_v1)", ctx);
                drainWalAndViewQueues();
                final LowerCaseCharSequenceHashSet deps = getViewDefinition("b1_v2_star").getDependencies().get("t");
                assertNotNull(deps);
                assertFalse("must not persist unmarked '*': " + deps, deps.contains("*"));
                assertFalse("must not persist '?*': " + deps, deps.contains(ViewDefinition.OTHER_READ_WILDCARD));
                assertTrue("must persist 'a': " + deps, deps.contains("a"));
                assertTrue("must persist '?secret': " + deps, deps.contains("?secret"));
                assertQuery("SELECT * FROM b1_v2_star")
                        .withContext(ctx)
                        .noLeakCheck()
                        .expectSize()
                        .returns("""
                                a\tsecret\tc
                                1\t999\t0
                                """);
                assertQuery("DECLARE @c := 1 SELECT * FROM b1_v2_star")
                        .withContext(ctx)
                        .noLeakCheck()
                        .failsWith("permission denied [table=t, column=secret]");
            }

            // Mixed view wildcard + direct column scan of the same table 't' must not become unmarked '*'.
            execute("CREATE VIEW mix_v1 AS (SELECT a FROM t)");
            execute("CREATE VIEW mix_v2 AS (DECLARE OVERRIDABLE @c := 0 SELECT *, @c AS c FROM mix_v1)");
            drainWalAndViewQueues();
            execute("ALTER VIEW mix_v1 AS (SELECT * FROM t)");
            drainWalAndViewQueues();
            execute("CREATE VIEW mix_v3 AS (SELECT m.a, m.secret, m.c FROM mix_v2 m JOIN (SELECT a FROM t) d ON (a))");
            drainWalAndViewQueues();
            final LowerCaseCharSequenceHashSet mixDeps = getViewDefinition("mix_v3").getDependencies().get("t");
            assertNotNull(mixDeps);
            assertFalse("mixed scan must not persist unmarked '*': " + mixDeps, mixDeps.contains("*"));
            assertTrue("mixed scan must persist 'a': " + mixDeps, mixDeps.contains("a"));

            // Direct SELECT * FROM t alongside a view scan legitimately records unmarked '*'.
            execute("CREATE VIEW direct_star AS (SELECT a, secret FROM mix_v2 UNION ALL SELECT * FROM t)");
            drainWalAndViewQueues();
            final LowerCaseCharSequenceHashSet directDeps = getViewDefinition("direct_star").getDependencies().get("t");
            assertNotNull(directDeps);
            assertEquals(1, directDeps.size());
            assertTrue("direct wildcard must persist '*': " + directDeps, directDeps.contains("*"));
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

    private static SqlExecutionContext allowViewsOnlyContext(String... allowedViews) {
        final LowerCaseCharSequenceHashSet allowed = new LowerCaseCharSequenceHashSet();
        for (String view : allowedViews) {
            allowed.add(view);
        }
        return new SqlExecutionContextImpl(engine, 1).with(
                new AllowAllSecurityContext() {
                    @Override
                    public void authorizeSelect(TableToken tableToken, @NotNull ObjList<CharSequence> columnNames) {
                        if ("t".equals(tableToken.getTableName())) {
                            final String col = columnNames.size() > 0 ? columnNames.getQuick(0).toString() : "*";
                            throw CairoException.authorization()
                                    .put("permission denied [table=").put(tableToken.getTableName())
                                    .put(", column=").put(col).put(']');
                        }
                    }

                    @Override
                    public void authorizeSelect(ViewDefinition viewDefinition) {
                        if (allowed.excludes(viewDefinition.getViewToken().getTableName())) {
                            throw CairoException.authorization()
                                    .put("permission denied [view=").put(viewDefinition.getViewToken().getTableName()).put(']');
                        }
                    }

                    @Override
                    public boolean isSelectAuthorized(ViewDefinition viewDefinition) {
                        return allowed.contains(viewDefinition.getViewToken().getTableName());
                    }
                },
                bindVariableService,
                null,
                -1,
                null
        );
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

    private static final class ReentrantAclSecurityContext extends AllowAllSecurityContext {
        private final Hook hook;
        private final String innerSql;
        private final boolean isLenderAuthorized;
        boolean hookRan;
        String lastObservedTableColumns;
        private boolean isInsideHook;

        private ReentrantAclSecurityContext(Hook hook, String innerSql, boolean isLenderAuthorized) {
            this.hook = hook;
            this.innerSql = innerSql;
            this.isLenderAuthorized = isLenderAuthorized;
        }

        @Override
        public void authorizeSelect(TableToken tableToken, @NotNull ObjList<CharSequence> columnNames) {
            if ("t".equals(tableToken.getTableName())) {
                if (hook == Hook.AUTHORIZE_TABLE_COLUMNS && !isInsideHook) {
                    runInnerSelect();
                }
                lastObservedTableColumns = columnNames.toString();
                for (int i = 0, n = columnNames.size(); i < n; i++) {
                    if (Chars.equalsIgnoreCase(columnNames.getQuick(i), "secret")) {
                        throw CairoException.authorization().put("permission denied [table=t, column=secret]");
                    }
                }
            }
        }

        @Override
        public void authorizeSelect(ViewDefinition viewDefinition) {
            if (hook == Hook.AUTHORIZE_VIEW && !isInsideHook && "v_in".equals(viewDefinition.getViewToken().getTableName())) {
                runInnerSelect();
            }
        }

        @Override
        public boolean isSelectAuthorized(ViewDefinition viewDefinition) {
            if (hook == Hook.IS_LENDER_AUTHORIZED && !isInsideHook) {
                runInnerSelect();
                return isLenderAuthorized;
            }
            return isLenderAuthorized;
        }

        private void runInnerSelect() {
            isInsideHook = true;
            try (
                    SqlExecutionContext innerCtx = new SqlExecutionContextImpl(engine, 1).with(this);
                    RecordCursorFactory factory = engine.select(innerSql, innerCtx);
                    RecordCursor cursor = factory.getCursor(innerCtx)
            ) {
                //noinspection StatementWithEmptyBody
                while (cursor.hasNext()) {
                    // drain
                }
                hookRan = true;
            } catch (SqlException e) {
                throw new AssertionError(e);
            } finally {
                isInsideHook = false;
            }
        }

        private enum Hook {
            AUTHORIZE_TABLE_COLUMNS,
            AUTHORIZE_VIEW,
            IS_LENDER_AUTHORIZED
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
