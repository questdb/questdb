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
import io.questdb.cairo.AbstractRecordCursorFactory;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.GenericRecordMetadata;
import io.questdb.cairo.ImplicitCastException;
import io.questdb.cairo.TableColumnMetadata;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.TableReferenceOutOfDateException;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.SqlExecutionRequirements;
import io.questdb.griffin.engine.table.ShowCreateDatabaseRecordCursorFactory;
import io.questdb.std.FlyweightMessageContainer;
import io.questdb.std.ObjList;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.CountingSqlExecutionCircuitBreaker;
import io.questdb.test.tools.LogCapture;
import io.questdb.test.tools.TableFunctionTestUtils;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.Test;

public class ShowCreateDatabaseTest extends AbstractCairoTest {
    // the order of the dump of createMatViewReadingViewThroughJoin() when m_mv is ordered by its base table only
    private static final String BASE_TABLE_ORDER = """
            a_base
            m_mv
            z_dim
            z_view
            """;
    private static final CountingSqlCompilerFactory COMPILER_FACTORY = new CountingSqlCompilerFactory();
    // the order of the dump of createMatViewReadingViewThroughJoin() when m_mv is ordered after everything it reads
    private static final String FULL_DEPENDENCY_ORDER = """
            a_base
            z_dim
            z_view
            m_mv
            """;

    @BeforeClass
    public static void setUpStatic() throws Exception {
        engineFactory = COMPILER_FACTORY.engineFactory();
        AbstractCairoTest.setUpStatic();
    }

    @Test
    public void testEmptyDatabaseReturnsNoRows() throws Exception {
        assertMemoryLeak(() -> {
            final ObjList<String> statements = dumpDatabase();
            Assert.assertEquals(0, statements.size());
        });
    }

    @Test
    public void testExcludesSystemTables() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table foo (ts timestamp, v double) timestamp(ts) partition by day wal");
            execute("create table bar (ts timestamp, v double) timestamp(ts) partition by day wal");
            drainWalQueue();

            final ObjList<String> statements = dumpDatabase();
            // exactly the two user tables are dumped; a leaked system/telemetry table would push the count up
            Assert.assertEquals(2, statements.size());
            final String dump = statements.toString();
            Assert.assertTrue(dump.contains("CREATE TABLE 'bar'"));
            Assert.assertTrue(dump.contains("CREATE TABLE 'foo'"));
            Assert.assertFalse("system tables must not be dumped", dump.contains("sys."));
            Assert.assertFalse("telemetry tables must not be dumped", dump.contains("telemetry"));
        });
    }

    @Test
    public void testObjectOrderingTablesThenMatViewsThenViews() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table base (ts timestamp, s symbol, v double) timestamp(ts) partition by day wal");
            execute("create materialized view mv as (select ts, s, avg(v) v from base sample by 1d) partition by day");
            execute("create view v as (select ts, s from base)");
            drainWalQueue();

            final String dump = dumpDatabase().toString();
            final int tableIdx = dump.indexOf("CREATE TABLE 'base'");
            final int matViewIdx = dump.indexOf("CREATE MATERIALIZED VIEW 'mv'");
            final int viewIdx = dump.indexOf("CREATE VIEW 'v'");

            Assert.assertTrue("table DDL must be present", tableIdx >= 0);
            Assert.assertTrue("materialized view DDL must be present", matViewIdx >= 0);
            Assert.assertTrue("view DDL must be present", viewIdx >= 0);
            Assert.assertTrue("table must precede materialized view", tableIdx < matViewIdx);
            Assert.assertTrue("materialized view must precede view", matViewIdx < viewIdx);
        });
    }

    @Test
    public void testIncludeAndExcludeFilterCategories() throws Exception {
        assertMemoryLeak(() -> {
            node1.setProperty(PropertyKey.CAIRO_WAL_ENABLED_DEFAULT, true);
            execute("create table base (ts timestamp, s symbol, v double) timestamp(ts) partition by day wal");
            execute("create materialized view mv as (select ts, s, avg(v) v from base sample by 1d) partition by day");
            execute("create view v as (select ts, s from base)");
            drainWalQueue();

            final String tablesOnly = dump("SHOW CREATE DATABASE INCLUDE (TABLES)");
            Assert.assertTrue(tablesOnly, tablesOnly.contains("CREATE TABLE 'base'"));
            Assert.assertFalse(tablesOnly, tablesOnly.contains("CREATE MATERIALIZED VIEW"));
            Assert.assertFalse(tablesOnly, tablesOnly.contains("CREATE VIEW 'v'"));

            final String schema = dump("SHOW CREATE DATABASE INCLUDE (SCHEMA)");
            Assert.assertTrue(schema, schema.contains("CREATE TABLE 'base'"));
            Assert.assertTrue(schema, schema.contains("CREATE MATERIALIZED VIEW 'mv'"));
            Assert.assertTrue(schema, schema.contains("CREATE VIEW 'v'"));

            final String noViews = dump("SHOW CREATE DATABASE EXCLUDE (VIEWS)");
            Assert.assertTrue(noViews, noViews.contains("CREATE TABLE 'base'"));
            Assert.assertTrue(noViews, noViews.contains("CREATE MATERIALIZED VIEW 'mv'"));
            Assert.assertFalse(noViews, noViews.contains("CREATE VIEW 'v'"));

            // default is INCLUDE ALL
            Assert.assertEquals(dump("SHOW CREATE DATABASE"), dump("SHOW CREATE DATABASE INCLUDE ALL"));
        });
    }

    @Test
    public void testIncludeExcludeClauseWithSubqueryFilter() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE foofx (ts TIMESTAMP, s SYMBOL) TIMESTAMP(ts) PARTITION BY YEAR BYPASS WAL");
            execute("CREATE TABLE bar (ts TIMESTAMP, s SYMBOL) TIMESTAMP(ts) PARTITION BY YEAR BYPASS WAL");

            // INCLUDE (...) consumes its own parentheses and leaves the subquery ')' for the WHERE.
            assertQuery("SELECT count() FROM ((SHOW CREATE DATABASE INCLUDE (TABLES)) WHERE ddl ILIKE '%fx%')")
                    .noLeakCheck().noRandomAccess().expectSize().returns("count\n1\n");
            // INCLUDE (ALL) behaves like the bare default.
            assertQuery("SELECT count() FROM ((SHOW CREATE DATABASE INCLUDE (ALL)) WHERE ddl ILIKE '%fx%')")
                    .noLeakCheck().noRandomAccess().expectSize().returns("count\n1\n");
            // A multi-category list exercises the comma path and the local ')' inside a subquery.
            assertQuery("SELECT count() FROM ((SHOW CREATE DATABASE INCLUDE (TABLES, VIEWS)) WHERE ddl ILIKE '%fx%')")
                    .noLeakCheck().noRandomAccess().expectSize().returns("count\n1\n");
            // EXCLUDE (TABLES) emits no table DDL, so the fx filter matches nothing.
            assertQuery("SELECT count() FROM ((SHOW CREATE DATABASE EXCLUDE (TABLES)) WHERE ddl ILIKE '%fx%')")
                    .noLeakCheck().noRandomAccess().expectSize().returns("count\n0\n");
            // CTE parsing owns the outer ')' while the INCLUDE list owns the local ')'.
            assertQuery("WITH db AS (SHOW CREATE DATABASE INCLUDE (TABLES)) SELECT count() FROM db WHERE ddl ILIKE '%fx%'")
                    .noLeakCheck().noRandomAccess().expectSize().returns("count\n1\n");
            // JOIN parsing owns the outer ')' while the INCLUDE list owns the local ')'.
            assertQuery("SELECT count() FROM long_sequence(1) CROSS JOIN (SHOW CREATE DATABASE INCLUDE (TABLES)) db")
                    .noLeakCheck().noRandomAccess().expectSize().returns("count\n2\n");
        });
    }

    @Test
    public void testIncludeRejectsMalformedClauses() throws Exception {
        assertMemoryLeak(() -> {
            assertExceptionNoLeakCheck("SHOW CREATE DATABASE INCLUDE (BOGUS)", 30, "unexpected category");
            assertExceptionNoLeakCheck("SHOW CREATE DATABASE INCLUDE ()", 30, "unexpected category");
            assertExceptionNoLeakCheck("SHOW CREATE DATABASE INCLUDE (TABLES,)", 37, "unexpected category");
            assertExceptionNoLeakCheck("SHOW CREATE DATABASE INCLUDE TABLES", 29, "'ALL' or '('");
            assertExceptionNoLeakCheck("SHOW CREATE DATABASE INCLUDE ALL garbage", 33, "garbage");
            // a non-INCLUDE/EXCLUDE token after DATABASE is left for the trailing-token check
            assertExceptionNoLeakCheck("SHOW CREATE DATABASE garbage", 21, "garbage");
            // a category list must be comma-separated
            assertExceptionNoLeakCheck("SHOW CREATE DATABASE INCLUDE (TABLES VIEWS)", 37, "',' or ')'");

            final String sql = "SELECT * FROM (SHOW CREATE DATABASE INCLUDE (TABLES)";
            final SqlException exception = Assert.assertThrows(
                    SqlException.class,
                    () -> assertExceptionNoLeakCheck(sql)
            );
            Assert.assertEquals(52, exception.getPosition());
            TestUtils.assertEquals("')' expected", exception.getFlyweightMessage());
        });
    }

    @Test
    public void testAclCategoriesParseToEmptyDumpInOss() throws Exception {
        assertMemoryLeak(() -> {
            node1.setProperty(PropertyKey.CAIRO_WAL_ENABLED_DEFAULT, true);
            execute("create table base (ts timestamp, s symbol, v double) timestamp(ts) partition by day wal");
            drainWalQueue();
            // the ACL categories are valid grammar but select no schema, so in OSS (no ACL) the dump is empty
            for (String category : new String[]{"USERS", "GROUPS", "SERVICE_ACCOUNTS", "PERMISSIONS", "ACL"}) {
                Assert.assertEquals(category, 0, dumpDatabase("SHOW CREATE DATABASE INCLUDE (" + category + ")").size());
            }
            // mixing an ACL category with a schema category still emits the schema object
            final String mixed = dump("SHOW CREATE DATABASE INCLUDE (PERMISSIONS, TABLES)");
            Assert.assertTrue(mixed, mixed.contains("CREATE TABLE 'base'"));
            // ALL is also accepted as a parenthesised category, equivalent to the bare default
            Assert.assertEquals(dump("SHOW CREATE DATABASE"), dump("SHOW CREATE DATABASE INCLUDE (ALL)"));
        });
    }

    @Test
    public void testExplainPlan() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table foo (ts timestamp, s symbol) timestamp(ts) partition by year bypass wal");
            assertQuery("SHOW CREATE DATABASE")
                    .noLeakCheck()
                    .withBatchPlan("""
                            -------------------------------------------------------
                            | Id | Operation     | Table                | Workers |
                            -------------------------------------------------------
                            |  0 | Function Scan | show_create_database |       1 |
                            -------------------------------------------------------
                            """)
                    .assertsPlan("show_create_database\n");
        });
    }

    @Test
    public void testMatViewWithTypedFilterDependencyOrdering() throws Exception {
        assertMemoryLeak(() -> {
            node1.setProperty(PropertyKey.CAIRO_WAL_ENABLED_DEFAULT, true);
            execute("create table base (ts timestamp, s symbol, d double, i int, l long, b boolean) timestamp(ts) partition by day wal");
            // a typed WHERE filter makes the compiled plan render double/int/long/boolean constants; walking that
            // plan to collect the base table exercises the value-rendering paths of the token collector
            execute("create materialized view mv with base base as (" +
                    "select ts, avg(d) d from base where d > 1.5 and i = 3 and l <> 100000000000 and b = true sample by 1h" +
                    ") partition by day");
            drainWalQueue();
            final String dump = dump("SHOW CREATE DATABASE");
            final int baseIdx = dump.indexOf("CREATE TABLE 'base'");
            final int mvIdx = dump.indexOf("CREATE MATERIALIZED VIEW 'mv'");
            Assert.assertTrue(dump, baseIdx >= 0 && mvIdx >= 0);
            Assert.assertTrue("base table must precede the mat view that reads it", baseIdx < mvIdx);
        });
    }

    @Test
    public void testMatViewCompileFailureFallsBackToBaseTable() throws Exception {
        assertMemoryLeak(() -> {
            node1.setProperty(PropertyKey.CAIRO_WAL_ENABLED_DEFAULT, true);
            execute("create table a_base (ts timestamp, k symbol, v double) timestamp(ts) partition by day wal");
            execute("create table z_dim (ts timestamp, k symbol, label string) timestamp(ts) partition by day wal");
            execute("create materialized view m_mv with base a_base as " +
                    "(select a_base.ts, z_dim.label, avg(a_base.v) v from a_base join z_dim on k sample by 1h) partition by day");
            drainWalQueue();

            // drop the joined dimension so the mat view SQL no longer compiles; dependency resolution must
            // swallow the compile failure and fall back to ordering by the base table, still emitting the view
            execute("drop table z_dim");
            drainWalQueue();

            for (String legacyPlannerSwitch : new String[]{"false", "true"}) {
                setProperty(PropertyKey.CAIRO_SQL_LEGACY_PLANNER_ENABLED, legacyPlannerSwitch);
                final String dump = dump("SHOW CREATE DATABASE");
                Assert.assertTrue(dump, dump.contains("CREATE MATERIALIZED VIEW 'm_mv'"));
                Assert.assertTrue(dump, dump.contains("CREATE TABLE 'a_base'"));
            }
        });
    }

    @Test
    public void testMatViewDependenciesUnderLegacyPlannerRunNoNewPlanner() throws Exception {
        assertMemoryLeak(() -> {
            createMatViewReadingViewThroughJoin();
            final int newPlannerCompiles = COMPILER_FACTORY.getNewPlannerCompiles();
            Assert.assertEquals(FULL_DEPENDENCY_ORDER, objectNames(dumpDatabase()));
            Assert.assertTrue(COMPILER_FACTORY.getNewPlannerCompiles() > newPlannerCompiles);

            setProperty(PropertyKey.CAIRO_SQL_LEGACY_PLANNER_ENABLED, "true");
            final int legacyNewPlannerCompiles = COMPILER_FACTORY.getNewPlannerCompiles();
            final int legacyCompiles = COMPILER_FACTORY.getLegacyCompiles();
            Assert.assertEquals(FULL_DEPENDENCY_ORDER, objectNames(dumpDatabase()));
            Assert.assertEquals(legacyNewPlannerCompiles, COMPILER_FACTORY.getNewPlannerCompiles());
            // the legacy planner compiles SHOW CREATE DATABASE and the SQL of m_mv
            Assert.assertEquals(legacyCompiles + 2, COMPILER_FACTORY.getLegacyCompiles());
        });
    }

    @Test
    public void testNewPlannerFailureFailsDumpUnlessCompileError() throws Exception {
        assertMemoryLeak(() -> {
            createMatViewReadingViewThroughJoin();
            final ObjList<Throwable> failures = newPlannerFailures();
            for (int i = 0, n = failures.size(); i < n; i++) {
                final Throwable failure = failures.getQuick(i);
                Throwable thrown = null;
                try {
                    dumpWhileNewPlannerFails(failure);
                } catch (Throwable th) {
                    thrown = th;
                }
                Assert.assertSame(failure, thrown);
                Assert.assertEquals(FULL_DEPENDENCY_ORDER, objectNames(dumpDatabase()));
            }
            Assert.assertEquals(BASE_TABLE_ORDER, objectNames(dumpWhileNewPlannerFails(SqlException.$(0, "compile error"))));
            Assert.assertEquals(BASE_TABLE_ORDER, objectNames(dumpWhileNewPlannerFails(CairoException.nonCritical().put("compile error"))));
        });
    }

    @Test
    public void testNewPlannerFailureLeavesLegacyPlannerDumpWhole() throws Exception {
        assertMemoryLeak(() -> {
            createMatViewReadingViewThroughJoin();
            setProperty(PropertyKey.CAIRO_SQL_LEGACY_PLANNER_ENABLED, "true");
            final ObjList<Throwable> failures = newPlannerFailures();
            failures.add(SqlException.$(0, "compile error"));
            failures.add(CairoException.nonCritical().put("compile error"));
            for (int i = 0, n = failures.size(); i < n; i++) {
                Assert.assertEquals(FULL_DEPENDENCY_ORDER, objectNames(dumpWhileNewPlannerFails(failures.getQuick(i))));
            }
        });
    }

    @Test
    public void testShowCreateUnknownObjectTypeFails() throws Exception {
        assertMemoryLeak(() -> assertExceptionNoLeakCheck(
                "SHOW CREATE WAREHOUSE",
                12,
                "expected 'TABLE' or 'VIEW' or 'MATERIALIZED VIEW' or 'LIVE VIEW' or 'DATABASE'"
        ));
    }

    @Test
    public void testIncludeViewsAndMatViewsInIsolation() throws Exception {
        assertMemoryLeak(() -> {
            node1.setProperty(PropertyKey.CAIRO_WAL_ENABLED_DEFAULT, true);
            execute("create table base (ts timestamp, s symbol, v double) timestamp(ts) partition by day wal");
            execute("create materialized view mv as (select ts, s, avg(v) v from base sample by 1d) partition by day");
            execute("create view v as (select ts, s from base)");
            drainWalQueue();

            final String viewsOnly = dump("SHOW CREATE DATABASE INCLUDE (VIEWS)");
            Assert.assertTrue(viewsOnly, viewsOnly.contains("CREATE VIEW 'v'"));
            Assert.assertFalse(viewsOnly, viewsOnly.contains("CREATE TABLE"));
            Assert.assertFalse(viewsOnly, viewsOnly.contains("CREATE MATERIALIZED VIEW"));

            final String matViewsOnly = dump("SHOW CREATE DATABASE INCLUDE (MATERIALIZED_VIEWS)");
            Assert.assertTrue(matViewsOnly, matViewsOnly.contains("CREATE MATERIALIZED VIEW 'mv'"));
            Assert.assertFalse(matViewsOnly, matViewsOnly.contains("CREATE TABLE"));
            Assert.assertFalse(matViewsOnly, matViewsOnly.contains("CREATE VIEW 'v'"));

            // EXCLUDE ALL -> empty dump
            Assert.assertEquals(0, dumpDatabase("SHOW CREATE DATABASE EXCLUDE ALL").size());
        });
    }

    @Test
    public void testFilteredSchemaDumpReplays() throws Exception {
        assertMemoryLeak(() -> {
            node1.setProperty(PropertyKey.CAIRO_WAL_ENABLED_DEFAULT, true);
            execute("create table base (ts timestamp, s symbol index, v double) timestamp(ts) partition by day wal dedup upsert keys(ts, s)");
            execute("create view v as (select ts, s from base)");
            drainWalQueue();

            final ObjList<String> before = dumpDatabase("SHOW CREATE DATABASE INCLUDE (SCHEMA)");
            execute("drop view v");
            execute("drop table base");
            drainWalQueue();
            for (int i = 0, n = before.size(); i < n; i++) {
                execute(before.getQuick(i));
            }
            drainWalQueue();

            final ObjList<String> after = dumpDatabase("SHOW CREATE DATABASE INCLUDE (SCHEMA)");
            Assert.assertEquals(before.size(), after.size());
            for (int i = 0, n = before.size(); i < n; i++) {
                Assert.assertEquals("statement " + i + " differs", before.getQuick(i), after.getQuick(i));
            }
        });
    }

    @Test
    public void testMatViewJoinDependencyOrdering() throws Exception {
        assertMemoryLeak(() -> {
            node1.setProperty(PropertyKey.CAIRO_WAL_ENABLED_DEFAULT, true);
            // m_mv joins z_join, which sorts AFTER the materialized view; ordering by base table
            // alone would emit m_mv before z_join and the replay would fail
            execute("create table a_base (ts timestamp, k symbol, v double) timestamp(ts) partition by day wal");
            execute("create table z_join (ts timestamp, k symbol, label string) timestamp(ts) partition by day wal");
            execute("create materialized view m_mv with base a_base as " +
                    "(select a_base.ts, z_join.label, avg(a_base.v) v from a_base join z_join on k sample by 1h) partition by day");
            drainWalQueue();

            final ObjList<String> before = dumpDatabase();
            final String dump = before.toString();
            final int joinIdx = dump.indexOf("CREATE TABLE 'z_join'");
            final int mvIdx = dump.indexOf("CREATE MATERIALIZED VIEW 'm_mv'");
            Assert.assertTrue(joinIdx >= 0 && mvIdx >= 0);
            Assert.assertTrue("joined table must precede the materialized view that reads it", joinIdx < mvIdx);

            execute("drop materialized view m_mv");
            execute("drop table z_join");
            execute("drop table a_base");
            drainWalQueue();
            for (int i = 0, n = before.size(); i < n; i++) {
                execute(before.getQuick(i));
            }
            drainWalQueue();

            final ObjList<String> after = dumpDatabase();
            Assert.assertEquals(before.size(), after.size());
            for (int i = 0, n = before.size(); i < n; i++) {
                Assert.assertEquals("statement " + i + " differs", before.getQuick(i), after.getQuick(i));
            }
        });
    }

    @Test
    public void testDeterministicSiblingDependencyOrdering() throws Exception {
        assertMemoryLeak(() -> {
            node1.setProperty(PropertyKey.CAIRO_WAL_ENABLED_DEFAULT, true);
            // a_view reads y_tab and z_tab, both of which sort AFTER a_view; the dependency sort must
            // emit the two siblings in a stable (name) order, not plan/graph iteration order
            execute("create table y_tab (k symbol, vy double)");
            execute("create table z_tab (k symbol, vz double)");
            execute("create view a_view as (select y_tab.k, y_tab.vy, z_tab.vz from y_tab join z_tab on k)");
            drainWalQueue();

            final ObjList<String> before = dumpDatabase();
            final String dump = before.toString();
            final int yIdx = dump.indexOf("CREATE TABLE 'y_tab'");
            final int zIdx = dump.indexOf("CREATE TABLE 'z_tab'");
            final int viewIdx = dump.indexOf("CREATE VIEW 'a_view'");
            Assert.assertTrue(yIdx >= 0 && zIdx >= 0 && viewIdx >= 0);
            Assert.assertTrue("dependencies must precede the dependent view", yIdx < viewIdx && zIdx < viewIdx);
            Assert.assertTrue("sibling dependencies must be emitted in deterministic name order", yIdx < zIdx);

            execute("drop view a_view");
            execute("drop table y_tab");
            execute("drop table z_tab");
            drainWalQueue();
            for (int i = 0, n = before.size(); i < n; i++) {
                execute(before.getQuick(i));
            }
            drainWalQueue();

            final ObjList<String> after = dumpDatabase();
            Assert.assertEquals(before.size(), after.size());
            for (int i = 0, n = before.size(); i < n; i++) {
                Assert.assertEquals("statement " + i + " differs", before.getQuick(i), after.getQuick(i));
            }
        });
    }

    @Test
    public void testMatViewMultiJoinDependencyOrdering() throws Exception {
        assertMemoryLeak(() -> {
            node1.setProperty(PropertyKey.CAIRO_WAL_ENABLED_DEFAULT, true);
            // m_mv joins two dimension tables, both sorting AFTER the mat view; the plan walk must
            // collect both joined tables so they are emitted before the mat view
            execute("create table a_base (ts timestamp, k symbol, v double) timestamp(ts) partition by day wal");
            execute("create table y_dim (ts timestamp, k symbol, y string) timestamp(ts) partition by day wal");
            execute("create table z_dim (ts timestamp, k symbol, z string) timestamp(ts) partition by day wal");
            execute("create materialized view m_mv with base a_base as " +
                    "(select a_base.ts, y_dim.y, z_dim.z, avg(a_base.v) v from a_base join y_dim on k join z_dim on k sample by 1h) partition by day");
            drainWalQueue();

            final ObjList<String> before = dumpDatabase();
            final String dump = before.toString();
            final int yIdx = dump.indexOf("CREATE TABLE 'y_dim'");
            final int zIdx = dump.indexOf("CREATE TABLE 'z_dim'");
            final int mvIdx = dump.indexOf("CREATE MATERIALIZED VIEW 'm_mv'");
            Assert.assertTrue(yIdx >= 0 && zIdx >= 0 && mvIdx >= 0);
            Assert.assertTrue("both joined tables must precede the materialized view", yIdx < mvIdx && zIdx < mvIdx);

            execute("drop materialized view m_mv");
            execute("drop table z_dim");
            execute("drop table y_dim");
            execute("drop table a_base");
            drainWalQueue();
            for (int i = 0, n = before.size(); i < n; i++) {
                execute(before.getQuick(i));
            }
            drainWalQueue();

            final ObjList<String> after = dumpDatabase();
            Assert.assertEquals(before.size(), after.size());
            for (int i = 0, n = before.size(); i < n; i++) {
                Assert.assertEquals("statement " + i + " differs", before.getQuick(i), after.getQuick(i));
            }
        });
    }

    @Test
    public void testDatabaseDumpEmitsLiveViewAndOrdersItAfterItsBase() throws Exception {
        assertMemoryLeak(() -> {
            node1.setProperty(PropertyKey.CAIRO_WAL_ENABLED_DEFAULT, true);
            node1.setProperty(PropertyKey.CAIRO_LIVE_VIEW_ENABLED, true);
            // a_lv sorts alphabetically BEFORE its base z_base, so a name-only order would
            // emit the live view first and its CREATE LIVE VIEW replay would fail; the
            // dependency edge must emit z_base first.
            execute("create table z_base (ts timestamp, x int) timestamp(ts) partition by day wal");
            execute("create live view a_lv flush every 1s start from now as " +
                    "select ts, x, count(*) over (partition by x order by ts rows between 1 preceding and current row) as rn from z_base where x > 0");
            drainWalQueue();

            final ObjList<String> before = dumpDatabase();
            final String dump = before.toString();
            // The live view must round-trip as CREATE LIVE VIEW, not fall through to
            // CREATE TABLE (the pre-fix behaviour discarded the LV definition entirely).
            final int baseIdx = dump.indexOf("CREATE TABLE 'z_base'");
            final int lvIdx = dump.indexOf("CREATE LIVE VIEW 'a_lv'");
            Assert.assertTrue("base table DDL must be present", baseIdx >= 0);
            Assert.assertTrue("live view DDL must be present", lvIdx >= 0);
            Assert.assertFalse("live view must not be dumped as a plain table", dump.contains("CREATE TABLE 'a_lv'"));
            Assert.assertTrue("the base table must precede the live view that reads it", baseIdx < lvIdx);

            // Full round-trip: tear everything down and replay the dump verbatim.
            execute("drop live view a_lv");
            execute("drop table z_base");
            drainWalQueue();
            for (int i = 0, n = before.size(); i < n; i++) {
                execute(before.getQuick(i));
            }
            drainWalQueue();

            final ObjList<String> after = dumpDatabase();
            Assert.assertEquals(before.size(), after.size());
            for (int i = 0, n = before.size(); i < n; i++) {
                Assert.assertEquals("statement " + i + " differs", before.getQuick(i), after.getQuick(i));
            }
        });
    }

    @Test
    public void testDatabaseDumpFiltersLiveViewsCategory() throws Exception {
        assertMemoryLeak(() -> {
            node1.setProperty(PropertyKey.CAIRO_WAL_ENABLED_DEFAULT, true);
            node1.setProperty(PropertyKey.CAIRO_LIVE_VIEW_ENABLED, true);
            execute("create table base (ts timestamp, x int) timestamp(ts) partition by day wal");
            execute("create live view lv flush every 1s start from now as " +
                    "select ts, x, count(*) over (partition by x order by ts rows between 1 preceding and current row) as rn from base where x > 0");
            drainWalQueue();

            final String liveViewsOnly = dump("SHOW CREATE DATABASE INCLUDE (LIVE_VIEWS)");
            Assert.assertTrue(liveViewsOnly, liveViewsOnly.contains("CREATE LIVE VIEW 'lv'"));
            Assert.assertFalse(liveViewsOnly, liveViewsOnly.contains("CREATE TABLE 'base'"));

            final String noLiveViews = dump("SHOW CREATE DATABASE EXCLUDE (LIVE_VIEWS)");
            Assert.assertTrue(noLiveViews, noLiveViews.contains("CREATE TABLE 'base'"));
            Assert.assertFalse(noLiveViews, noLiveViews.contains("CREATE LIVE VIEW 'lv'"));

            // Live views are part of SCHEMA.
            final String schema = dump("SHOW CREATE DATABASE INCLUDE (SCHEMA)");
            Assert.assertTrue(schema, schema.contains("CREATE LIVE VIEW 'lv'"));
        });
    }

    @Test
    public void testReplayRecreatesEveryObject() throws Exception {
        assertMemoryLeak(() -> {
            // SHOW CREATE TABLE emits WAL implicitly, so replay needs the WAL default on
            node1.setProperty(PropertyKey.CAIRO_WAL_ENABLED_DEFAULT, true);
            execute("create table base (ts timestamp, s symbol index, v double) timestamp(ts) partition by day wal dedup upsert keys(ts, s)");
            execute("create table plain (a int, b string)");
            execute("create materialized view mv as (select ts, s, avg(v) v from base sample by 1h) partition by day");
            execute("create view v as (select ts, s from base)");
            drainWalQueue();

            final String inventoryBefore = inventory();
            final ObjList<String> before = dumpDatabase();
            Assert.assertEquals(4, before.size());

            // tear everything down in reverse dependency order
            execute("drop view v");
            execute("drop materialized view mv");
            execute("drop table base");
            execute("drop table plain");
            drainWalQueue();

            // replaying the whole dump on the empty database must recreate every object
            for (int i = 0, n = before.size(); i < n; i++) {
                execute(before.getQuick(i));
            }
            drainWalQueue();

            Assert.assertEquals(inventoryBefore, inventory());

            // the dump is a fixpoint: re-dumping after replay yields byte-identical DDL,
            // including the materialized view and view bodies
            final ObjList<String> after = dumpDatabase();
            Assert.assertEquals(before.size(), after.size());
            for (int i = 0, n = before.size(); i < n; i++) {
                Assert.assertEquals("statement " + i + " differs", before.getQuick(i), after.getQuick(i));
            }
        });
    }

    @Test
    public void testSubqueryFilterForms() throws Exception {
        assertMemoryLeak(() -> {
            execute("CREATE TABLE foofx (ts TIMESTAMP, s SYMBOL) TIMESTAMP(ts) PARTITION BY YEAR BYPASS WAL");
            execute("CREATE TABLE bar (ts TIMESTAMP, s SYMBOL) TIMESTAMP(ts) PARTITION BY YEAR BYPASS WAL");

            // The nested WHERE form reproduces the reported query shape.
            assertQuery("SELECT count() FROM ((SHOW CREATE DATABASE) WHERE ddl ILIKE '%fx%')")
                    .noLeakCheck().noRandomAccess().expectSize().returns("count\n1\n");
            // Check the surviving row without pinning the complete DDL text.
            assertQuery("""
                    SELECT (ddl ILIKE '%foofx%' AND ddl ILIKE '%create table%') ok
                    FROM (SHOW CREATE DATABASE)
                    WHERE ddl ILIKE '%fx%'""")
                    .noLeakCheck().noRandomAccess().returns("ok\ntrue\n");
            // ORDER BY and LIMIT wrap the filtered SHOW result.
            assertQuery("""
                    SELECT count() FROM (
                        (SHOW CREATE DATABASE)
                        WHERE ddl ILIKE '%create table%'
                        ORDER BY ddl
                        LIMIT 1
                    )""")
                    .noLeakCheck().noRandomAccess().expectSize().returns("count\n1\n");
            // CTE parsing owns the closing ')' around SHOW CREATE DATABASE.
            assertQuery("WITH db AS (SHOW CREATE DATABASE) SELECT count() FROM db WHERE ddl ILIKE '%fx%'")
                    .noLeakCheck().noRandomAccess().expectSize().returns("count\n1\n");
            // JOIN parsing owns the closing ')' around SHOW CREATE DATABASE.
            assertQuery("SELECT count() FROM long_sequence(1) CROSS JOIN (SHOW CREATE DATABASE) db")
                    .noLeakCheck().noRandomAccess().expectSize().returns("count\n2\n");
        });
    }

    @Test
    public void testTableDdlRoundTripIsByteIdentical() throws Exception {
        assertMemoryLeak(() -> {
            node1.setProperty(PropertyKey.CAIRO_WAL_ENABLED_DEFAULT, true);
            execute("create table base (ts timestamp, s symbol index, v double) timestamp(ts) partition by day wal dedup upsert keys(ts, s)");
            execute("create table plain (a int, b string)");
            drainWalQueue();

            final ObjList<String> before = dumpDatabase();
            Assert.assertEquals(2, before.size());

            execute("drop table base");
            execute("drop table plain");
            drainWalQueue();

            for (int i = 0, n = before.size(); i < n; i++) {
                execute(before.getQuick(i));
            }
            drainWalQueue();

            final ObjList<String> after = dumpDatabase();
            Assert.assertEquals(before.size(), after.size());
            for (int i = 0, n = before.size(); i < n; i++) {
                Assert.assertEquals("statement " + i + " differs", before.getQuick(i), after.getQuick(i));
            }
        });
    }

    @Test
    public void testTablesDumpExercisesCursorContract() throws Exception {
        assertMemoryLeak(() -> {
            node1.setProperty(PropertyKey.CAIRO_WAL_ENABLED_DEFAULT, true);
            execute("create table alpha (ts timestamp, v double) timestamp(ts) partition by day wal");
            execute("create table beta (ts timestamp, s symbol) timestamp(ts) partition by day wal");
            drainWalQueue();

            // Drive the cursor through the standard builder so the second cursor pass, toTop()
            // re-read, calculateSize() cross-check, and variable-column checks all run against
            // ShowCreateDatabaseCursor. The hand-rolled dumpDatabase() helper only iterates once,
            // so a toTop() reset bug on this multi-row cursor would otherwise pass undetected.
            assertQuery("SHOW CREATE DATABASE INCLUDE (TABLES)")
                    .noRandomAccess()
                    .returns("""
                            ddl
                            CREATE TABLE 'alpha' (\s
                            \tts TIMESTAMP,
                            \tv DOUBLE
                            ) timestamp(ts) PARTITION BY DAY;
                            CREATE TABLE 'beta' (\s
                            \tts TIMESTAMP,
                            \ts SYMBOL
                            ) timestamp(ts) PARTITION BY DAY;
                            """);
        });
    }

    @Test
    public void testViewOnViewDependencyOrdering() throws Exception {
        assertMemoryLeak(() -> {
            node1.setProperty(PropertyKey.CAIRO_WAL_ENABLED_DEFAULT, true);
            execute("create table base (ts timestamp, s symbol, v double) timestamp(ts) partition by day wal");
            // a_view depends on z_view: a plain alphabetical order (a before z) would be unreplayable
            execute("create view z_view as (select ts, s, v from base)");
            execute("create view a_view as (select ts, s from z_view)");
            drainWalQueue();

            final ObjList<String> before = dumpDatabase();
            final String dump = before.toString();
            final int baseIdx = dump.indexOf("CREATE TABLE 'base'");
            final int zIdx = dump.indexOf("CREATE VIEW 'z_view'");
            final int aIdx = dump.indexOf("CREATE VIEW 'a_view'");
            Assert.assertTrue(baseIdx >= 0 && zIdx >= 0 && aIdx >= 0);
            Assert.assertTrue("base must precede z_view", baseIdx < zIdx);
            Assert.assertTrue("dependency z_view must precede dependent a_view", zIdx < aIdx);

            // drop in reverse dependency order, then the dump must replay cleanly
            execute("drop view a_view");
            execute("drop view z_view");
            execute("drop table base");
            drainWalQueue();
            for (int i = 0, n = before.size(); i < n; i++) {
                execute(before.getQuick(i));
            }
            drainWalQueue();

            final ObjList<String> after = dumpDatabase();
            Assert.assertEquals(before.size(), after.size());
            for (int i = 0, n = before.size(); i < n; i++) {
                Assert.assertEquals("statement " + i + " differs", before.getQuick(i), after.getQuick(i));
            }
        });
    }

    @Test
    public void testViewReadOnlyInHavingDependencyOrdering() throws Exception {
        assertMemoryLeak(() -> {
            node1.setProperty(PropertyKey.CAIRO_WAL_ENABLED_DEFAULT, true);
            execute("create table base (ts timestamp, s symbol, v double) timestamp(ts) partition by day wal");
            // each dependent reads z_view only in a sub-query of a HAVING clause, the last one through a variable
            execute("create view z_view as (select s from base where v > 1)");
            final String[][] dependents = {
                    {"view a_view", "create view a_view as (select s, count() c from base group by s having s in (select s from z_view))"},
                    {"materialized view a_mv", "create materialized view a_mv as (select ts, s, count() c from base sample by 1h having s in (select s from z_view)) partition by day"},
                    {"materialized view a_mv", """
                            create materialized view a_mv with base base as (
                              select b.ts, count() n
                              from (declare @x := (select s from z_view)
                                    base b join (select s, count() c from base group by s having s in @x) d on b.s = d.s)
                              sample by 1h
                            ) partition by day"""}
            };
            for (String[] dependent : dependents) {
                execute(dependent[1]);
                drainWalAndMatViewQueues();

                final ObjList<String> before = dumpDatabase();
                final String dump = before.toString();
                final int viewIndex = dump.indexOf("CREATE VIEW 'z_view'");
                final int dependentIndex = dump.indexOf(dependent[0].startsWith("view") ? "CREATE VIEW 'a_view'" : "CREATE MATERIALIZED VIEW 'a_mv'");
                Assert.assertTrue(dump, viewIndex >= 0 && dependentIndex > viewIndex);

                execute("drop " + dependent[0]);
                execute("drop view z_view");
                execute("drop table base");
                drainWalQueue();
                for (int i = 0, n = before.size(); i < n; i++) {
                    execute(before.getQuick(i));
                }
                drainWalQueue();

                final ObjList<String> after = dumpDatabase();
                Assert.assertEquals(before.size(), after.size());
                for (int i = 0, n = before.size(); i < n; i++) {
                    Assert.assertEquals("statement " + i + " differs", before.getQuick(i), after.getQuick(i));
                }
                execute("drop " + dependent[0]);
                drainWalQueue();
            }
        });
    }

    @Test
    public void testMatViewOnViewDependencyOrdering() throws Exception {
        assertMemoryLeak(() -> {
            node1.setProperty(PropertyKey.CAIRO_WAL_ENABLED_DEFAULT, true);
            // a_mv reads s_view, which is inlined to its base table during compilation, so the plan
            // walk never sees s_view. The view name must still be collected as a dependency, otherwise
            // a_mv (which sorts before s_view) emits first and the replay fails: s_view does not exist
            execute("create table base (ts timestamp, s symbol, v double) timestamp(ts) partition by day wal");
            execute("create view s_view as (select ts, s, v from base)");
            execute("create materialized view a_mv as (select ts, s, avg(v) v from s_view sample by 1d) partition by day");
            drainWalQueue();

            final ObjList<String> before = dumpDatabase();
            final String dump = before.toString();
            final int viewIdx = dump.indexOf("CREATE VIEW 's_view'");
            final int mvIdx = dump.indexOf("CREATE MATERIALIZED VIEW 'a_mv'");
            Assert.assertTrue(viewIdx >= 0 && mvIdx >= 0);
            Assert.assertTrue("the view must precede the materialized view that reads it", viewIdx < mvIdx);

            execute("drop materialized view a_mv");
            execute("drop view s_view");
            execute("drop table base");
            drainWalQueue();
            for (int i = 0, n = before.size(); i < n; i++) {
                execute(before.getQuick(i));
            }
            drainWalQueue();

            final ObjList<String> after = dumpDatabase();
            Assert.assertEquals(before.size(), after.size());
            for (int i = 0, n = before.size(); i < n; i++) {
                Assert.assertEquals("statement " + i + " differs", before.getQuick(i), after.getQuick(i));
            }
        });
    }

    @Test
    public void testMatViewNamesViewOnlyInUnusedCteWhileViewReadsMatViewDumpReplays() throws Exception {
        assertMemoryLeak(() -> {
            node1.setProperty(PropertyKey.CAIRO_WAL_ENABLED_DEFAULT, true);
            // a_mv names z_view only in a CTE it never reads, and z_view reads a_mv. Replaying a_mv
            // needs only t, since nothing resolves an unused CTE, while replaying z_view needs a_mv,
            // so a_mv must come first even though the parser expanded z_view inside a_mv's text
            execute("create table t (ts timestamp, s symbol, x long) timestamp(ts) partition by day wal");
            execute("create view z_view as (select ts, s, x from t)");
            execute("create materialized view a_mv as (" +
                    "with u as (select ts, s, x from z_view) select ts, count() c from t sample by 1d" +
                    ") partition by day");
            drainWalQueue();
            execute("create or replace view z_view as (select ts, c from a_mv)");
            drainWalQueue();

            assertDumpReplays("CREATE MATERIALIZED VIEW 'a_mv'", "CREATE VIEW 'z_view'");
        });
    }

    @Test
    public void testMatViewReadsViewThroughDeepLateralDumpLogsOnce() throws Exception {
        assertMemoryLeak(() -> {
            node1.setProperty(PropertyKey.CAIRO_WAL_ENABLED_DEFAULT, true);
            // each LATERAL join over a sub-query shares that sub-query between the join and the
            // decorrelated outer reference, so the model graph reaches z_view by 3^6 routes
            execute("create table t (ts timestamp, s symbol, x long) timestamp(ts) partition by day wal");
            execute("create view z_view as (select ts, s, x from t)");
            execute("create materialized view a_mv with base t as (select o.ts, count() c from ("
                    + lateralNest(6, "select ts, x from z_view") + ") o sample by 1d) partition by day");
            drainWalQueue();

            final LogCapture capture = new LogCapture();
            capture.start();
            try {
                final ObjList<String> dump = dumpDatabase("SHOW CREATE DATABASE EXCLUDE (VIEWS)");
                Assert.assertEquals(2, dump.size());
                TestUtils.assertContains(dump.getQuick(0), "CREATE TABLE 't'");
                TestUtils.assertContains(dump.getQuick(1), "CREATE MATERIALIZED VIEW 'a_mv'");
                capture.drain();
                capture.assertOnlyOnce("object depends on an object excluded from the database dump[^\\n]*a_mv[^\\n]*z_view");
            } finally {
                capture.stop();
            }
            assertDumpReplays("CREATE VIEW 'z_view'", "CREATE MATERIALIZED VIEW 'a_mv'");
        });
    }

    @Test
    public void testMatViewReadsViewThroughSubQueryShapesDumpReplays() throws Exception {
        assertMemoryLeak(() -> {
            node1.setProperty(PropertyKey.CAIRO_WAL_ENABLED_DEFAULT, true);
            // a_mv reads z_view, which sorts after it, only from a sub-query in its WHERE clause
            final String[] predicates = {
                    "s in (select s from z_view)",
                    "x > (select max(x) from z_view)",
                    "s in (select s from t union all select s from z_view)",
                    "s in (select a.s from t a join z_view b on a.s = b.s)",
                    "x > (select max(o.x) from (" + lateralNest(2, "select ts, x from z_view") + ") o)",
                    "x > (select count() from t pivot ("
                            + "sum(x) for s in (select 'a' s from long_sequence(1) union select s from z_view) group by ts))",
                    "x > (select count() from t sample by 1d from (select min(ts) from z_view) to '2025-01-02')",
                    "x > (select count() from t sample by 1d from '2025-01-01' to (select max(ts) from z_view))",
                    "x > (select count() from t sample by 1d from (select min(ts) from z_view) to (select max(ts) from z_view))",
                    "x > (select count() from t pivot (sum(case when x > (select max(x) from z_view) then x else 0 end) for s in ('a') group by ts))",
                    "x > (select count() from t pivot (sum(x) for (case when x > (select max(x) from z_view) then s else 'a' end) in ('a') group by ts))",
            };
            for (String predicate : predicates) {
                execute("create table t (ts timestamp, s symbol, x long) timestamp(ts) partition by day wal");
                execute("create view z_view as (select ts, s, x from t)");
                execute("create materialized view a_mv as (select ts, count() c from t where " + predicate + " sample by 1d) partition by day");
                drainWalQueue();
                assertDumpReplays("CREATE VIEW 'z_view'", "CREATE MATERIALIZED VIEW 'a_mv'");
                execute("drop materialized view a_mv");
                execute("drop view z_view");
                execute("drop table t");
                drainWalQueue();
            }
        });
    }

    @Test
    public void testMatViewReadsViewThroughDeepSubQueryDumpReplays() throws Exception {
        assertMemoryLeak(() -> {
            node1.setProperty(PropertyKey.CAIRO_WAL_ENABLED_DEFAULT, true);
            // a_mv reads z_view, which sorts after it, only through a scalar sub-query nested 16 deep
            createMatViewReadingViewThroughDeepSubQuery();
            assertDumpReplays("CREATE VIEW 'z_view'", "CREATE MATERIALIZED VIEW 'a_mv'");
        });
    }

    @Test
    public void testMatViewReadsViewThroughDeepSubQueryExcludedFromDumpLogsOnce() throws Exception {
        assertMemoryLeak(() -> {
            node1.setProperty(PropertyKey.CAIRO_WAL_ENABLED_DEFAULT, true);
            createMatViewReadingViewThroughDeepSubQuery();

            final LogCapture capture = new LogCapture();
            capture.start();
            try {
                final ObjList<String> dump = dumpDatabase("SHOW CREATE DATABASE EXCLUDE (VIEWS)");
                Assert.assertEquals(2, dump.size());
                TestUtils.assertContains(dump.getQuick(0), "CREATE TABLE 't'");
                TestUtils.assertContains(dump.getQuick(1), "CREATE MATERIALIZED VIEW 'a_mv'");
                capture.drain();
                capture.assertOnlyOnce("object depends on an object excluded from the database dump[^\\n]*a_mv[^\\n]*z_view");
            } finally {
                capture.stop();
            }
        });
    }

    @Test
    public void testMatViewReadsViewThroughSelectListSubQueryDumpReplays() throws Exception {
        assertMemoryLeak(() -> {
            node1.setProperty(PropertyKey.CAIRO_WAL_ENABLED_DEFAULT, true);
            // a_mv reads z_view, which sorts after it, only from a scalar sub-query in its select list
            execute("create table t (ts timestamp, s symbol, x long) timestamp(ts) partition by day wal");
            execute("create view z_view as (select ts, s, x from t)");
            execute("create materialized view a_mv as (" +
                    "select ts, (select max(x) from z_view) = null m, count() c from t sample by 1d" +
                    ") partition by day");
            drainWalQueue();
            assertDumpReplays("CREATE VIEW 'z_view'", "CREATE MATERIALIZED VIEW 'a_mv'");
        });
    }

    @Test
    public void testViewOnMatViewDependencyOrdering() throws Exception {
        assertMemoryLeak(() -> {
            node1.setProperty(PropertyKey.CAIRO_WAL_ENABLED_DEFAULT, true);
            // a_view reads z_mv (a materialized view); matviews are physical and not inlined, so the
            // view graph records the dependency by name. a_view (sorting first) must still emit after z_mv
            execute("create table base (ts timestamp, s symbol, v double) timestamp(ts) partition by day wal");
            execute("create materialized view z_mv as (select ts, s, avg(v) v from base sample by 1d) partition by day");
            execute("create view a_view as (select ts, s from z_mv)");
            drainWalQueue();

            final ObjList<String> before = dumpDatabase();
            final String dump = before.toString();
            final int mvIdx = dump.indexOf("CREATE MATERIALIZED VIEW 'z_mv'");
            final int viewIdx = dump.indexOf("CREATE VIEW 'a_view'");
            Assert.assertTrue(mvIdx >= 0 && viewIdx >= 0);
            Assert.assertTrue("the materialized view must precede the view that reads it", mvIdx < viewIdx);

            execute("drop view a_view");
            execute("drop materialized view z_mv");
            execute("drop table base");
            drainWalQueue();
            for (int i = 0, n = before.size(); i < n; i++) {
                execute(before.getQuick(i));
            }
            drainWalQueue();

            final ObjList<String> after = dumpDatabase();
            Assert.assertEquals(before.size(), after.size());
            for (int i = 0, n = before.size(); i < n; i++) {
                Assert.assertEquals("statement " + i + " differs", before.getQuick(i), after.getQuick(i));
            }
        });
    }

    @Test
    public void testDumpBindsMatViewPivotWithSelectedEngine() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table trades (ts timestamp, k symbol, v double) timestamp(ts) partition by day wal");
            execute("create table categories (cat varchar)");
            execute("insert into categories values ('blue')");
            execute("""
                    create materialized view a_mv with base trades as (
                        select z.ts, count() c from trades z cross join (
                            select * from (select k,v from trades) pivot(sum(v) for k in (select cat from categories))
                        ) p sample by 1h
                    ) partition by day""");
            drainWalAndMatViewQueues();
            for (QueryEngine queryEngine : QueryEngine.values()) {
                final ObjList<QueryEngine> reads = new ObjList<>();
                try (
                        SqlExecutionContext context = new SqlExecutionContextImpl(engine, 1) {
                            @Override
                            public TableReader getReader(TableToken token, long metadataVersion) {
                                if ("categories".equals(token.getTableName())) {
                                    reads.add(getQueryEngine());
                                }
                                return super.getReader(token, metadataVersion);
                            }
                        }.with(sqlExecutionContext.getSecurityContext());
                        SqlCompiler compiler = engine.getSqlCompiler()
                ) {
                    context.setQueryEngine(queryEngine);
                    final StringSink ddl = new StringSink();
                    TestUtils.printSql(compiler, context, "SHOW CREATE DATABASE INCLUDE (SCHEMA)", ddl);
                    TestUtils.assertContains(ddl, "CREATE MATERIALIZED VIEW 'a_mv'");
                    Assert.assertTrue(reads.size() > 0);
                    for (int i = 0; i < reads.size(); i++) {
                        Assert.assertSame(queryEngine, reads.getQuick(i));
                    }
                }
            }
        });
    }

    @Test
    public void testViewPivotOverDumpKeepsDependencyOrder() throws Exception {
        // A view's PIVOT IN subquery runs while CREATE VIEW, ALTER VIEW, COMPILE VIEW and the view compiler
        // job derive the view's columns, and there it may not use an administrative function. The dump it
        // reads compiles a_mv's SQL to order a_mv after z_src, which a_mv reads and which calls one. That
        // compile only walks a_mv's plan, so the restriction must not fail it: the dump would order a_mv by
        // its base table only, and the view would store its columns in an order that its reads do not return.
        assertMemoryLeak(() -> {
            final String functionName = "admin_cursor";
            final ObjList<TableFunctionTestUtils.CloseCountingRecordCursorFactory> factories = new ObjList<>();
            TableFunctionTestUtils.register(
                    engine,
                    functionName,
                    SqlExecutionRequirements.REQUIRES_ENTERPRISE_SECURITY_CONTEXT,
                    factories
            );
            try {
                execute("CREATE TABLE trades (ts TIMESTAMP, k SYMBOL, v DOUBLE) TIMESTAMP(ts) PARTITION BY DAY WAL");
                execute("CREATE VIEW z_src AS (SELECT ts, k, v FROM trades)");
                execute("CREATE MATERIALIZED VIEW a_mv AS (SELECT ts, count() c FROM z_src SAMPLE BY 1h) PARTITION BY DAY");
                drainWalAndMatViewQueues();
                execute("ALTER VIEW z_src AS (SELECT trades.ts, trades.k, trades.v FROM trades CROSS JOIN " + functionName + "())");
                execute("CREATE TABLE data (cat VARCHAR, val INT)");
                execute("INSERT INTO data VALUES ('tb', 1), ('vw', 2), ('mv', 3)");
                drainWalAndViewQueues();

                // the dump emits trades, then z_src, then a_mv, whatever its view compile restricts
                final String viewSql = """
                        SELECT * FROM data PIVOT (SUM(val) FOR cat IN (
                            SELECT CASE
                                WHEN ddl LIKE 'CREATE MATERIALIZED VIEW%' THEN 'mv'
                                WHEN ddl LIKE 'CREATE VIEW%' THEN 'vw'
                                ELSE 'tb'
                            END
                            FROM (SHOW CREATE DATABASE INCLUDE (SCHEMA))
                        ))""";
                execute("CREATE VIEW pv AS (" + viewSql + ")");
                assertPivotViewColumnOrder();

                execute("ALTER VIEW pv AS (" + viewSql + ")");
                assertPivotViewColumnOrder();

                execute("COMPILE VIEW pv");
                drainViewQueue();
                assertQuery("SELECT view_status, invalidation_reason FROM views() WHERE view_name = 'pv'")
                        .noLeakCheck()
                        .noRandomAccess()
                        .returns("""
                                view_status\tinvalidation_reason
                                valid\t
                                """);
                assertPivotViewColumnOrder();
            } finally {
                TableFunctionTestUtils.unregister(engine, functionName);
            }
        });
    }

    @Test
    public void testCancellationPropagates() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table t1 (ts timestamp, v double) timestamp(ts) partition by day bypass wal");
            execute("create table t2 (ts timestamp, v double) timestamp(ts) partition by day bypass wal");

            // a cancelled dump must surface immediately, never be mistaken for a benign drop race
            final Throwable thrown = runExpectingFailure(new HookedDatabaseFactory(
                    ShowCreateDatabaseRecordCursorFactory.INCLUDE_TABLES,
                    token -> "t2".contentEquals(token.getTableName())
                            ? new ThrowingObjectFactory(null, CairoException.queryCancelled())
                            : null
            ));

            Assert.assertTrue("cancellation must propagate", thrown instanceof CairoException);
            Assert.assertTrue("cancellation must not be swallowed as a drop race", ((CairoException) thrown).isCancellation());
        });
    }

    @Test
    public void testDumpHonorsCircuitBreaker() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table t1 (ts timestamp, v double) timestamp(ts) partition by day bypass wal");
            execute("create table t2 (ts timestamp, v double) timestamp(ts) partition by day bypass wal");

            // the whole dump is built eagerly, so it must consult the circuit breaker per object to stay
            // cancellable even when no per-object factory happens to throw (e.g. a plain tables-only dump)
            final SqlExecutionCircuitBreaker original = sqlExecutionContext.getCircuitBreaker();
            final CountingSqlExecutionCircuitBreaker counting = new CountingSqlExecutionCircuitBreaker(original);
            ((SqlExecutionContextImpl) sqlExecutionContext).with(counting);
            try {
                final ObjList<String> statements = dumpDatabase("SHOW CREATE DATABASE INCLUDE (TABLES)");
                Assert.assertEquals(2, statements.size());
                Assert.assertTrue("dump must consult the circuit breaker at least once per object", counting.getCheckCount() >= 2);
            } finally {
                ((SqlExecutionContextImpl) sqlExecutionContext).with(original);
            }
        });
    }

    @Test
    public void testFilteredDumpEmitsDependentWithoutDependency() throws Exception {
        assertMemoryLeak(() -> {
            node1.setProperty(PropertyKey.CAIRO_WAL_ENABLED_DEFAULT, true);
            execute("create table base (ts timestamp, s symbol, v double) timestamp(ts) partition by day wal");
            execute("create materialized view mv as (select ts, s, avg(v) v from base sample by 1d) partition by day");
            drainWalQueue();

            // INCLUDE (MATERIALIZED_VIEWS) excludes the base table from the dump, but the mat view is still
            // emitted and its DDL references the absent base - a deliberately partial dump. The factory logs a
            // warning for this case; here we pin the observable contract: the dependent is present, the
            // filtered-out dependency is not.
            final String matViewsOnly = dump("SHOW CREATE DATABASE INCLUDE (MATERIALIZED_VIEWS)");
            Assert.assertTrue(matViewsOnly, matViewsOnly.contains("CREATE MATERIALIZED VIEW 'mv'"));
            Assert.assertTrue("mat view DDL still references its base table", matViewsOnly.contains("base"));
            Assert.assertFalse("filtered-out base table must not be emitted", matViewsOnly.contains("CREATE TABLE 'base'"));
        });
    }

    @Test
    public void testConcurrentDropOfFirstTableSkipsItAndEmitsRest() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table aaa_victim (ts timestamp, v double) timestamp(ts) partition by day bypass wal");
            execute("create table bbb_keep (ts timestamp, v double) timestamp(ts) partition by day bypass wal");
            execute("create table ccc_keep (ts timestamp, v double) timestamp(ts) partition by day bypass wal");

            // aaa_victim sorts first, so the very first emit resolves a table this hook drops in the same
            // window. Proves the loop skips a vanished object even at position zero and still emits the rest.
            final boolean[] fired = {false};
            final ObjList<String> statements = drive(new HookedDatabaseFactory(
                    ShowCreateDatabaseRecordCursorFactory.INCLUDE_TABLES,
                    token -> {
                        if (!fired[0] && "aaa_victim".contentEquals(token.getTableName())) {
                            fired[0] = true;
                            executeQuietly("drop table aaa_victim");
                        }
                        return null; // resolve the real per-object factory against the now-dropped table
                    }
            ));

            Assert.assertTrue("drop hook must have fired", fired[0]);
            final String dump = statements.toString();
            Assert.assertEquals(dump, 2, statements.size());
            Assert.assertFalse("dropped table must be skipped", dump.contains("aaa_victim"));
            Assert.assertTrue(dump, dump.contains("CREATE TABLE 'bbb_keep'"));
            Assert.assertTrue(dump, dump.contains("CREATE TABLE 'ccc_keep'"));
        });
    }

    @Test
    public void testConcurrentDropOfMatViewSkipsIt() throws Exception {
        assertMemoryLeak(() -> {
            node1.setProperty(PropertyKey.CAIRO_WAL_ENABLED_DEFAULT, true);
            execute("create table base (ts timestamp, s symbol, v double) timestamp(ts) partition by day wal");
            execute("create materialized view mv_drop as (select ts, s, avg(v) v from base sample by 1d) partition by day");
            drainWalQueue();

            final boolean[] fired = {false};
            final ObjList<String> statements = drive(new HookedDatabaseFactory(
                    ShowCreateDatabaseRecordCursorFactory.INCLUDE_SCHEMA,
                    token -> {
                        if (!fired[0] && "mv_drop".contentEquals(token.getTableName())) {
                            fired[0] = true;
                            executeQuietly("drop materialized view mv_drop");
                            drainWalQueue();
                        }
                        return null;
                    }
            ));

            Assert.assertTrue("materialized view drop hook must have fired", fired[0]);
            final String dump = statements.toString();
            Assert.assertEquals(dump, 1, statements.size());
            Assert.assertTrue(dump, dump.contains("CREATE TABLE 'base'"));
            Assert.assertFalse("dropped materialized view must be skipped", dump.contains("mv_drop"));
        });
    }

    @Test
    public void testConcurrentDropOfViewSkipsIt() throws Exception {
        assertMemoryLeak(() -> {
            node1.setProperty(PropertyKey.CAIRO_WAL_ENABLED_DEFAULT, true);
            execute("create table base (ts timestamp, s symbol, v double) timestamp(ts) partition by day wal");
            execute("create view v_drop as (select ts, s from base)");
            drainWalQueue();

            // A view reads its DDL from an on-disk definition that lingers briefly after a DROP, so the view
            // factory would not throw and the dump would emit stale DDL. The pre-emit liveness check skips the
            // view as soon as it leaves the registry. Drop v_drop while the earlier 'base' object is emitting,
            // so the liveness check (not the per-object factory) is what catches the vanish.
            final boolean[] fired = {false};
            final ObjList<String> statements = drive(new HookedDatabaseFactory(
                    ShowCreateDatabaseRecordCursorFactory.INCLUDE_SCHEMA,
                    token -> {
                        if (!fired[0] && "base".contentEquals(token.getTableName())) {
                            fired[0] = true;
                            executeQuietly("drop view v_drop");
                        }
                        return null;
                    }
            ));

            Assert.assertTrue("view drop hook must have fired", fired[0]);
            final String dump = statements.toString();
            Assert.assertEquals(dump, 1, statements.size());
            Assert.assertTrue(dump, dump.contains("CREATE TABLE 'base'"));
            Assert.assertFalse("dropped view must be skipped", dump.contains("v_drop"));
        });
    }

    @Test
    public void testPreEmitLivenessCheckSkipsTableDroppedBeforeEmit() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table aaa_keep (ts timestamp, v double) timestamp(ts) partition by day bypass wal");
            execute("create table zzz_victim (ts timestamp, v double) timestamp(ts) partition by day bypass wal");

            // Drop the later object while the earlier one is emitting: the victim never reaches its per-object
            // factory because the pre-emit liveness check skips it first. Distinct from the backstop tests,
            // where the drop lands inside the victim's own factory and the catch path handles it.
            final boolean[] fired = {false};
            final ObjList<String> statements = drive(new HookedDatabaseFactory(
                    ShowCreateDatabaseRecordCursorFactory.INCLUDE_TABLES,
                    token -> {
                        if (!fired[0] && "aaa_keep".contentEquals(token.getTableName())) {
                            fired[0] = true;
                            executeQuietly("drop table zzz_victim");
                        }
                        return null;
                    }
            ));

            Assert.assertTrue("drop hook must have fired", fired[0]);
            final String dump = statements.toString();
            Assert.assertEquals(dump, 1, statements.size());
            Assert.assertTrue(dump, dump.contains("CREATE TABLE 'aaa_keep'"));
            Assert.assertFalse("object dropped before its emit must be skipped", dump.contains("zzz_victim"));
        });
    }

    @Test
    public void testConcurrentRecreateUnderSameNameSkipsStaleObject() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table aaa_keep (ts timestamp, v double) timestamp(ts) partition by day bypass wal");
            execute("create table victim (ts timestamp, v double) timestamp(ts) partition by day bypass wal");

            // drop then immediately recreate victim under the same name: the snapshotted token is now stale,
            // so the per-object SHOW CREATE resolves a different identity. The best-effort dump skips it rather
            // than emitting a freshly created object that was never part of the snapshot.
            final boolean[] fired = {false};
            final ObjList<String> statements = drive(new HookedDatabaseFactory(
                    ShowCreateDatabaseRecordCursorFactory.INCLUDE_TABLES,
                    token -> {
                        if (!fired[0] && "victim".contentEquals(token.getTableName())) {
                            fired[0] = true;
                            executeQuietly("drop table victim");
                            executeQuietly("create table victim (ts timestamp, x int) timestamp(ts) partition by day bypass wal");
                        }
                        return null;
                    }
            ));

            Assert.assertTrue("recreate hook must have fired", fired[0]);
            final String dump = statements.toString();
            Assert.assertEquals(dump, 1, statements.size());
            Assert.assertTrue(dump, dump.contains("CREATE TABLE 'aaa_keep'"));
            Assert.assertFalse("stale victim must be skipped", dump.contains("victim"));
        });
    }

    @Test
    public void testConcurrentRecreateLiveViewUnderSameNameSkipsReplacement() throws Exception {
        assertMemoryLeak(() -> {
            node1.setProperty(PropertyKey.CAIRO_WAL_ENABLED_DEFAULT, true);
            node1.setProperty(PropertyKey.CAIRO_LIVE_VIEW_ENABLED, true);
            execute("create table base (ts timestamp, x int) timestamp(ts) partition by day wal");
            execute("create live view victim_lv flush every 1s start from now as " +
                    "select ts, x, count(*) over (partition by x order by ts rows between 1 preceding and current row) as rn from base where x > 0");
            drainWalQueue();

            // The hook runs after appendObjectDdl's token-identity pre-check, but before the live-view
            // delegate opens its cursor. The replacement was not part of the dump snapshot and must not
            // be emitted even though standalone SHOW CREATE LIVE VIEW follows same-name replacement.
            final boolean[] fired = {false};
            final ObjList<String> statements = drive(new HookedDatabaseFactory(
                    ShowCreateDatabaseRecordCursorFactory.INCLUDE_SCHEMA,
                    token -> {
                        if (!fired[0] && "victim_lv".contentEquals(token.getTableName())) {
                            fired[0] = true;
                            executeQuietly("drop live view victim_lv");
                            executeQuietly("create live view victim_lv flush every 2s start from now as " +
                                    "select ts, x, count(*) over (partition by x order by ts rows between 2 preceding and current row) as rn from base where x > 1");
                            drainWalQueue();
                        }
                        return null;
                    }
            ));

            Assert.assertTrue("live-view recreate hook must have fired", fired[0]);
            final String dump = statements.toString();
            Assert.assertEquals(dump, 1, statements.size());
            Assert.assertTrue(dump, dump.contains("CREATE TABLE 'base'"));
            Assert.assertFalse("replacement live view must be skipped", dump.contains("victim_lv"));
        });
    }

    @Test
    public void testGenuineCairoExceptionForPresentObjectPropagates() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table t1 (ts timestamp, v double) timestamp(ts) partition by day bypass wal");
            execute("create table t2 (ts timestamp, v double) timestamp(ts) partition by day bypass wal");

            // t2 is never dropped; a non-cancellation failure for a still-present object is a real error
            // and must abort the dump rather than be silently skipped.
            final Throwable thrown = runExpectingFailure(new HookedDatabaseFactory(
                    ShowCreateDatabaseRecordCursorFactory.INCLUDE_TABLES,
                    token -> "t2".contentEquals(token.getTableName())
                            ? new ThrowingObjectFactory(null, CairoException.nonCritical().put("disk read boom"))
                            : null
            ));

            Assert.assertTrue("a genuine error must propagate", thrown instanceof CairoException);
            Assert.assertFalse("a genuine error must not be flagged as cancellation", ((CairoException) thrown).isCancellation());
            TestUtils.assertContains(((FlyweightMessageContainer) thrown).getFlyweightMessage(), "disk read boom");
        });
    }

    @Test
    public void testGenuineSqlExceptionForPresentObjectPropagates() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table t1 (ts timestamp, v double) timestamp(ts) partition by day bypass wal");
            execute("create table t2 (ts timestamp, v double) timestamp(ts) partition by day bypass wal");

            // t2 is never dropped; a delegate that fails for a still-present object is a real error and must
            // abort the dump rather than be mistaken for a vanished object.
            final Throwable thrown = runExpectingFailure(new HookedDatabaseFactory(
                    ShowCreateDatabaseRecordCursorFactory.INCLUDE_TABLES,
                    token -> "t2".contentEquals(token.getTableName())
                            ? new ThrowingObjectFactory(SqlException.$(0, "boom while building t2"), null)
                            : null
            ));

            Assert.assertTrue("a genuine error must propagate", thrown instanceof SqlException);
            TestUtils.assertContains(((FlyweightMessageContainer) thrown).getFlyweightMessage(), "boom while building t2");
        });
    }

    @Test
    public void testTableReferenceOutOfDateIsSkipped() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table t1 (ts timestamp, v double) timestamp(ts) partition by day bypass wal");
            execute("create table t2 (ts timestamp, v double) timestamp(ts) partition by day bypass wal");

            // a stale-reference signal means the object's identity changed between snapshot and emit;
            // the dump skips it deterministically without consulting the registry.
            final boolean[] fired = {false};
            final ObjList<String> statements = drive(new HookedDatabaseFactory(
                    ShowCreateDatabaseRecordCursorFactory.INCLUDE_TABLES,
                    token -> {
                        if ("t2".contentEquals(token.getTableName())) {
                            fired[0] = true;
                            return new ThrowingObjectFactory(null, TableReferenceOutOfDateException.of(token));
                        }
                        return null;
                    }
            ));

            Assert.assertTrue("stale-reference hook must have fired", fired[0]);
            final String dump = statements.toString();
            Assert.assertEquals(dump, 1, statements.size());
            Assert.assertTrue(dump, dump.contains("CREATE TABLE 't1'"));
            Assert.assertFalse("stale-reference object must be skipped", dump.contains("t2"));
        });
    }

    @Test
    public void testTimeoutInterruptionPropagates() throws Exception {
        assertMemoryLeak(() -> {
            execute("create table t1 (ts timestamp, v double) timestamp(ts) partition by day bypass wal");
            execute("create table t2 (ts timestamp, v double) timestamp(ts) partition by day bypass wal");

            // a timed-out dump must surface, never be mistaken for a benign drop race
            final Throwable thrown = runExpectingFailure(new HookedDatabaseFactory(
                    ShowCreateDatabaseRecordCursorFactory.INCLUDE_TABLES,
                    token -> "t2".contentEquals(token.getTableName())
                            ? new ThrowingObjectFactory(null, CairoException.queryTimedOut())
                            : null
            ));

            Assert.assertTrue("timeout must propagate", thrown instanceof CairoException);
            Assert.assertTrue("timeout must not be swallowed as a drop race", ((CairoException) thrown).isInterruption());
        });
    }

    // checks that the first DDL precedes the second in the dump, then drops every object in reverse
    // dump order, replays the dump and checks that a re-dump matches it statement for statement
    private static void assertDumpReplays(String earlierDdl, String laterDdl) throws Exception {
        final ObjList<String> before = dumpDatabase();
        Assert.assertEquals(3, before.size());
        final String dump = before.toString();
        final int earlierIdx = dump.indexOf(earlierDdl);
        final int laterIdx = dump.indexOf(laterDdl);
        Assert.assertTrue(dump, earlierIdx >= 0 && laterIdx >= 0);
        Assert.assertTrue(dump, earlierIdx < laterIdx);

        for (int i = before.size() - 1; i >= 0; i--) {
            final String ddl = before.getQuick(i);
            final String name = ddl.substring(ddl.indexOf('\'') + 1, ddl.indexOf('\'', ddl.indexOf('\'') + 1));
            if (ddl.startsWith("CREATE MATERIALIZED VIEW")) {
                execute("drop materialized view " + name);
            } else if (ddl.startsWith("CREATE VIEW")) {
                execute("drop view " + name);
            } else {
                execute("drop table " + name);
            }
        }
        drainWalQueue();
        for (int i = 0, n = before.size(); i < n; i++) {
            execute(before.getQuick(i));
        }
        drainWalQueue();

        final ObjList<String> after = dumpDatabase();
        Assert.assertEquals(before.size(), after.size());
        for (int i = 0, n = before.size(); i < n; i++) {
            Assert.assertEquals("statement " + i + " differs", before.getQuick(i), after.getQuick(i));
        }
    }

    // m_mv joins z_view, which reads z_dim, and filters on a sub-query over a table function; z_dim and z_view sort
    // after m_mv
    private static void createMatViewReadingViewThroughJoin() throws SqlException {
        node1.setProperty(PropertyKey.CAIRO_WAL_ENABLED_DEFAULT, true);
        execute("CREATE TABLE a_base (ts TIMESTAMP, k SYMBOL, v DOUBLE) TIMESTAMP(ts) PARTITION BY DAY WAL");
        execute("CREATE TABLE z_dim (ts TIMESTAMP, k SYMBOL, label STRING) TIMESTAMP(ts) PARTITION BY DAY WAL");
        execute("CREATE VIEW z_view AS (SELECT k, label FROM z_dim)");
        execute("""
                CREATE MATERIALIZED VIEW m_mv WITH BASE a_base AS (
                    SELECT a_base.ts, z_view.label, max(a_base.v) v
                    FROM a_base JOIN z_view ON k
                    WHERE a_base.v < (SELECT max(x) FROM long_sequence(10))
                    SAMPLE BY 1h
                ) PARTITION BY DAY""");
        drainWalAndMatViewQueues();
    }

    private static void createMatViewReadingViewThroughDeepSubQuery() throws SqlException {
        execute("create table t (ts timestamp, s symbol, x long) timestamp(ts) partition by day wal");
        execute("create view z_view as (select ts, s, x from t)");
        String q = "SELECT max(x) x FROM z_view";
        for (int i = 0; i < 16; i++) {
            q = "SELECT max(x) x FROM t WHERE x > (" + q + ")";
        }
        execute("create materialized view a_mv as (select ts, count() c from t where x > (" + q + ") sample by 1d) partition by day");
        drainWalQueue();
    }

    private static String lateralNest(int depth, String innermost) {
        String q = innermost;
        for (int i = 0; i < depth; i++) {
            q = "select o.ts, o.x from (" + q + ") o join lateral (select count() c from t where t.ts <= o.ts) l on true";
        }
        return q;
    }

    private static String inventory() throws Exception {
        sink.clear();
        printSql("SELECT table_name, table_type FROM tables() ORDER BY table_name, table_type");
        return sink.toString();
    }

    private static String dump(String sql) throws Exception {
        return dumpDatabase(sql).toString();
    }

    private static ObjList<String> dumpDatabase() throws Exception {
        return dumpDatabase("SHOW CREATE DATABASE");
    }

    private static ObjList<String> dumpDatabase(String sql) throws Exception {
        final ObjList<String> statements = new ObjList<>();
        try (RecordCursorFactory factory = select(sql)) {
            try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                final Record record = cursor.getRecord();
                while (cursor.hasNext()) {
                    statements.add(record.getVarcharA(0).toString());
                }
            }
        }
        return statements;
    }

    // drives a directly-constructed dump factory through the cursor, collecting one statement per row
    private static ObjList<String> drive(ShowCreateDatabaseRecordCursorFactory factory) throws SqlException {
        final ObjList<String> statements = new ObjList<>();
        try (RecordCursorFactory f = factory; RecordCursor cursor = f.getCursor(sqlExecutionContext)) {
            final Record record = cursor.getRecord();
            while (cursor.hasNext()) {
                statements.add(record.getVarcharA(0).toString());
            }
        }
        return statements;
    }

    // runs DDL from inside a per-object hook, where checked exceptions cannot propagate
    // opens SHOW CREATE DATABASE, compiled beforehand, while the entry points of the new planner fail with failure
    private static ObjList<String> dumpWhileNewPlannerFails(Throwable failure) throws Exception {
        final ObjList<String> statements = new ObjList<>();
        try (RecordCursorFactory factory = select("SHOW CREATE DATABASE")) {
            COMPILER_FACTORY.setNewPlannerFailure(failure);
            try (RecordCursor cursor = factory.getCursor(sqlExecutionContext)) {
                final Record record = cursor.getRecord();
                while (cursor.hasNext()) {
                    statements.add(record.getVarcharA(0).toString());
                }
            } finally {
                COMPILER_FACTORY.setNewPlannerFailure(null);
            }
        }
        return statements;
    }

    private static void executeQuietly(String sql) {
        try {
            execute(sql);
        } catch (SqlException e) {
            throw new RuntimeException(e);
        }
    }

    // the failures of the new planner that are neither a SqlException nor a CairoException a compile error raises: its
    // defects, the interruptions of the dump and the errors of the JVM
    private static ObjList<Throwable> newPlannerFailures() {
        final ObjList<Throwable> failures = new ObjList<>();
        failures.add(ImplicitCastException.instance().put("implicit cast defect"));
        failures.add(new IllegalStateException("illegal state defect"));
        failures.add(new NullPointerException("null pointer defect"));
        failures.add(new AssertionError("assertion defect"));
        failures.add(CairoException.queryCancelled());
        failures.add(CairoException.queryTimedOut());
        failures.add(new OutOfMemoryError("out of memory failure"));
        failures.add(new StackOverflowError("stack overflow failure"));
        return failures;
    }

    // the name of each object of the dump, one per line, in the order the dump emits them
    private static String objectNames(ObjList<String> dump) {
        final StringSink names = new StringSink();
        for (int i = 0, n = dump.size(); i < n; i++) {
            final String ddl = dump.getQuick(i);
            final int lo = ddl.indexOf('\'') + 1;
            names.put(ddl, lo, ddl.indexOf('\'', lo)).put('\n');
        }
        return names.toString();
    }

    // drives a dump expected to fail, returning the thrown error (or null) while always closing the factory
    private static Throwable runExpectingFailure(ShowCreateDatabaseRecordCursorFactory factory) {
        try (RecordCursorFactory f = factory) {
            try (RecordCursor cursor = f.getCursor(sqlExecutionContext)) {
                //noinspection StatementWithEmptyBody
                while (cursor.hasNext()) {
                    // drain
                }
            }
            return null;
        } catch (Throwable t) {
            return t;
        }
    }

    private static GenericRecordMetadata stubMetadata() {
        final GenericRecordMetadata metadata = new GenericRecordMetadata();
        metadata.add(new TableColumnMetadata("ddl", ColumnType.VARCHAR));
        return metadata;
    }

    // the columns pv stores, in the order a read of pv returns them
    private void assertPivotViewColumnOrder() throws Exception {
        assertQuery("SELECT \"column\", type FROM (SHOW COLUMNS FROM pv)")
                .noLeakCheck()
                .noRandomAccess()
                .returns("""
                        column\ttype
                        tb\tLONG
                        vw\tLONG
                        mv\tLONG
                        """);
        assertQuery("SELECT * FROM pv")
                .noLeakCheck()
                .noRandomAccess()
                .expectSize()
                .returns("""
                        tb\tvw\tmv
                        1\t2\t3
                        """);
    }

    @FunctionalInterface
    private interface PerObjectHook {
        // Returns a replacement per-object factory for this token, or null to fall back to the real one.
        // The hook may perform a side effect (such as dropping the object) to simulate a concurrent DDL
        // landing between the token snapshot and this object's emit.
        RecordCursorFactory replace(TableToken token);
    }

    // A dump factory that routes each per-object SHOW CREATE through a test hook, so a test can drop the
    // object or substitute a throwing delegate exactly at emit time.
    private static final class HookedDatabaseFactory extends ShowCreateDatabaseRecordCursorFactory {
        private final PerObjectHook hook;

        private HookedDatabaseFactory(int includeMask, PerObjectHook hook) {
            super(includeMask);
            this.hook = hook;
        }

        @Override
        protected RecordCursorFactory matViewFactory(TableToken token) {
            final RecordCursorFactory replacement = hook.replace(token);
            return replacement != null ? replacement : super.matViewFactory(token);
        }

        @Override
        protected RecordCursorFactory liveViewFactory(TableToken token) {
            final RecordCursorFactory replacement = hook.replace(token);
            return replacement != null ? replacement : super.liveViewFactory(token);
        }

        @Override
        protected RecordCursorFactory tableFactory(TableToken token) {
            final RecordCursorFactory replacement = hook.replace(token);
            return replacement != null ? replacement : super.tableFactory(token);
        }

        @Override
        protected RecordCursorFactory viewFactory(TableToken token) {
            final RecordCursorFactory replacement = hook.replace(token);
            return replacement != null ? replacement : super.viewFactory(token);
        }
    }

    // A per-object factory whose getCursor always throws, simulating a delegate failure during emit.
    private static final class ThrowingObjectFactory extends AbstractRecordCursorFactory {
        private final RuntimeException runtimeError;
        private final SqlException sqlError;

        private ThrowingObjectFactory(SqlException sqlError, RuntimeException runtimeError) {
            super(stubMetadata());
            this.sqlError = sqlError;
            this.runtimeError = runtimeError;
        }

        @Override
        public RecordCursor getCursor(SqlExecutionContext executionContext) throws SqlException {
            if (sqlError != null) {
                throw sqlError;
            }
            throw runtimeError;
        }

        @Override
        public boolean recordCursorSupportsRandomAccess() {
            return false;
        }

        @Override
        public void toPlan(PlanSink sink) {
            sink.type("throwing");
        }
    }
}
