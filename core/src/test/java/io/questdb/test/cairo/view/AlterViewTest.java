/*+*****************************************************************************
 *     ___                  _   ____  ____
 *    / _ \ _   _  ___  ___| |_|  _ \| __ )
 *   | | | | | | |/ _ \/ __| __| | | |  _ \
 *   | |_| | |_| |  __/\__ \ |_| |_| | |_) |
 *    \__\_\\__,_|\___||___/\__|____/|____/
 *
 *  Copyright (c) 2014-2019 Appsicle
 *  Copyright (c) 2019-2024 QuestDB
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
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.security.AllowAllSecurityContext;
import io.questdb.cairo.view.ViewDefinition;
import io.questdb.griffin.SqlCompilerImpl;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.std.FilesFacade;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.Utf8s;
import io.questdb.test.std.TestFilesFacadeImpl;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.util.concurrent.atomic.AtomicBoolean;

public class AlterViewTest extends AbstractViewTest {
    private static final String BATCH_PLAN_QUERY1 = """
            QUERY PLAN
            -------------------------------------------
            | Id | Operation       | Table  | Workers |
            -------------------------------------------
            |  0 | Stream Group By |        |       1 |
            |* 1 | └─Table Scan    | table1 |       1 |
            -------------------------------------------
            
              0 - keys: [ts, k]
                  values: [max(v) AS v_max]
              1 - filter: v > 5
            """;
    private static final String BATCH_PLAN_QUERY2 = """
            QUERY PLAN
            -------------------------------------------
            | Id | Operation       | Table  | Workers |
            -------------------------------------------
            |  0 | Stream Group By |        |       1 |
            |* 1 | └─Table Scan    | table1 |       1 |
            -------------------------------------------
            
              0 - keys: [ts, k]
                  values: [min(v) AS v_min]
              1 - filter: v > 6
            """;
    private static final String BATCH_PLAN_QUERY3 = """
            QUERY PLAN
            -----------------------------------------------
            | Id | Operation           | Table  | Workers |
            -----------------------------------------------
            |  0 | Projection          |        |       1 |
            |* 1 | └─Hash Join         |        |       1 |
            |  2 |   ├─Table Scan      | table1 |       1 |
            |  3 |   └─Hash Build      |        |       1 |
            |* 4 |     └─Interval Scan | table2 |       1 |
            -----------------------------------------------
            
              0 - columns: [t1.ts, t2.v]
              1 - condition: t1.k = t2.k
              4 - intervals: ts in [1970-01-01T00:01:00.000001Z, +inf)
            """;

    @Test
    public void testAlterView() throws Exception {
        assertMemoryLeak(() -> {
            createTable(TABLE1);
            createTable(TABLE2);

            final String query1 = "select ts, k, max(v) as v_max from " + TABLE1 + " where v > 5";
            createView(VIEW1, query1, TABLE1);

            assertQueryAndDualPlan(
                    """
                            ts\tk\tv_max
                            1970-01-01T00:01:00.000000Z\tk6\t6
                            1970-01-01T00:01:10.000000Z\tk7\t7
                            1970-01-01T00:01:20.000000Z\tk8\t8
                            """,
                    VIEW1,
                    null,
                    false,
                    false,
                    """
                            QUERY PLAN
                            Async Stream Group By workers: 1
                              segmentKey: ts
                              keys: [ts,k]
                              values: [max(v)]
                              filter: 5<v
                                PageFrame
                                    Row forward scan
                                    Frame forward scan on: table1
                            """,
                    BATCH_PLAN_QUERY1,
                    VIEW1
            );

            assertViewMetadata("{" +
                    "\"columnCount\":3," +
                    "\"columns\":[" +
                    "{\"index\":0,\"name\":\"ts\",\"type\":\"TIMESTAMP\"}," +
                    "{\"index\":1,\"name\":\"k\",\"type\":\"SYMBOL\"}," +
                    "{\"index\":2,\"name\":\"v_max\",\"type\":\"LONG\"}" +
                    "]," +
                    "\"timestampIndex\":-1" +
                    "}");

            final String query2 = "select ts, k, min(v) as v_min from " + TABLE1 + " where v > 6";
            alterView(query2, TABLE1);

            assertQueryAndDualPlan(
                    """
                            ts\tk\tv_min
                            1970-01-01T00:01:10.000000Z\tk7\t7
                            1970-01-01T00:01:20.000000Z\tk8\t8
                            """,
                    VIEW1,
                    null,
                    false,
                    false,
                    """
                            QUERY PLAN
                            Async Stream Group By workers: 1
                              segmentKey: ts
                              keys: [ts,k]
                              values: [min(v)]
                              filter: 6<v
                                PageFrame
                                    Row forward scan
                                    Frame forward scan on: table1
                            """,
                    BATCH_PLAN_QUERY2,
                    VIEW1
            );

            assertViewMetadata("{" +
                    "\"columnCount\":3," +
                    "\"columns\":[" +
                    "{\"index\":0,\"name\":\"ts\",\"type\":\"TIMESTAMP\"}," +
                    "{\"index\":1,\"name\":\"k\",\"type\":\"SYMBOL\"}," +
                    "{\"index\":2,\"name\":\"v_min\",\"type\":\"LONG\"}" +
                    "]," +
                    "\"timestampIndex\":-1" +
                    "}");

            final String query3 = "select t1.ts, t2.v from " + TABLE1 + " t1 join " + TABLE2 + " t2 on k where t2.ts > '1970-01-01T00:01:00'";
            alterView(query3, TABLE1, TABLE2);

            assertQueryAndDualPlan(
                    """
                            ts\tv
                            1970-01-01T00:01:10.000000Z\t7
                            1970-01-01T00:01:20.000000Z\t8
                            """,
                    VIEW1, null, false, false,
                    """
                            QUERY PLAN
                            SelectedRecord
                                Hash Join Light
                                  condition: t2.k=t1.k
                                  symbolKeyJoin: true
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: table1
                                    Hash
                                        PageFrame
                                            Row forward scan
                                            Interval forward scan on: table2
                                              intervals: [("1970-01-01T00:01:00.000001Z","MAX")]
                            """,
                    BATCH_PLAN_QUERY3,
                    VIEW1
            );

            assertViewMetadata("{" +
                    "\"columnCount\":2," +
                    "\"columns\":[" +
                    "{\"index\":0,\"name\":\"ts\",\"type\":\"TIMESTAMP\"}," +
                    "{\"index\":1,\"name\":\"v\",\"type\":\"LONG\"}" +
                    "]," +
                    "\"timestampIndex\":-1" +
                    "}");
        });
    }

    @Test
    public void testAlterViewFailingToWriteTheDefinitionKeepsTheStorageError() throws Exception {
        // A failure to write the definition file reaches the caller as the storage error it is, not as an error in
        // the statement. ALTER VIEW recorded the definition in the view's WAL before, and the WAL apply writes it.
        final AtomicBoolean isWriteFailing = new AtomicBoolean();
        final FilesFacade ff = new TestFilesFacadeImpl() {
            @Override
            public long openRW(LPSZ name, int opts) {
                if (Utf8s.endsWithAscii(name, ViewDefinition.VIEW_DEFINITION_FILE_NAME) && isWriteFailing.compareAndSet(true, false)) {
                    return -1;
                }
                return super.openRW(name, opts);
            }
        };
        // the engine pools a compiler under the default facade first, as a test that ran before this one does, and a
        // compiler writes the definition through the facade it was built with, so ALTER VIEW runs on one of its own
        assertMemoryLeak(() -> createTableWithRows("x"));
        assertMemoryLeak(ff, () -> {
            execute("CREATE VIEW v AS (SELECT a FROM x)");
            drainWalAndViewQueues();
            final String viewSql = "SELECT a, a * 2 b FROM x";
            isWriteFailing.set(true);
            try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
                execute(compiler, "ALTER VIEW v AS (" + viewSql + ")");
                Assert.fail("expected the write of the definition to fail");
            } catch (SqlException e) {
                Assert.fail("the storage error became an error in the statement: " + e.getFlyweightMessage());
            } catch (CairoException e) {
                Assert.assertFalse(e.isAuthorizationError());
                TestUtils.assertContains(e.getFlyweightMessage(), "could not open read-write [file=");
                TestUtils.assertContains(e.getFlyweightMessage(), ViewDefinition.VIEW_DEFINITION_FILE_NAME + ']');
            }
            Assert.assertFalse(isWriteFailing.get());
            assertViewDefinition("v", "SELECT a FROM x", "x");

            drainWalAndViewQueues();
            assertViewDefinition("v", viewSql, "x");
            assertViewDefinitionFile("v", viewSql);
            assertViewSelect("SELECT * FROM v", """
                    a\tb
                    1\t2
                    2\t4
                    """);
        });
    }

    @Test
    public void testAlterViewReadsNoRowOfTheBody() throws Exception {
        // A read of the view keeps the ORDER BY of the sub-query under the aggregate, whose result depends on the
        // order, and the sort holds every row of x, more than the sort memory allows. ALTER VIEW and CREATE OR REPLACE
        // VIEW, like CREATE VIEW, open no cursor of the plan of the body, so they record the body, which a read then
        // runs out of memory for. The new planner drops an ORDER BY under an aggregate whose result does not depend on
        // the order, such as sum(), so the body aggregates with first().
        final boolean isBatch = isBatchEngine();
        if (!isBatch) {
            setProperty(PropertyKey.CAIRO_SQL_SORT_KEY_MAX_BYTES, 16_384);
            setProperty(PropertyKey.CAIRO_SQL_SORT_LIGHT_VALUE_MAX_BYTES, 16_384);
        }
        assertMemoryLeak(() -> {
            execute("CREATE TABLE x AS (SELECT x a, x * 7 % 10_000 b, timestamp_sequence(0, 1_000_000) ts FROM long_sequence(10_000)) TIMESTAMP(ts) PARTITION BY DAY");
            drainWalQueue();
            final String viewSql = "SELECT first(a) s FROM (SELECT * FROM x ORDER BY b)";
            if (isBatch) {
                // CAIRO_SQL_SORT_*_MAX_BYTES caps LEGACY's EncodedSort only; on BATCH, guard the
                // view DDL and subsequent read with CAIRO_QUERY_MEMORY_LIMIT_BYTES instead.
                setProperty(PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES, 32_768);
            }
            execute("CREATE VIEW v AS (SELECT first(a) s FROM x)");
            drainWalAndViewQueues();
            execute("ALTER VIEW v AS (" + viewSql + ")");
            drainWalAndViewQueues();
            assertViewDefinition("v", viewSql, "x");
            execute("ALTER VIEW v AS (SELECT first(a) s FROM x)");
            drainWalAndViewQueues();
            execute("CREATE OR REPLACE VIEW v AS (" + viewSql + ")");
            drainWalAndViewQueues();
            assertViewDefinition("v", viewSql, "x");
            if (!isBatch) {
                // CAIRO_SQL_SORT_*_MAX_BYTES caps LEGACY's EncodedSort key/value buffers only.
                assertExceptionNoLeakCheck("SELECT * FROM v", 0, "memory exceeded in EncodedSort");
            }
            assertBatchMemoryLimit("SELECT * FROM v", 32_768);
        });
    }

    @Test
    public void testAlterViewRejectsInvalidColumnName() throws Exception {
        // explicitly enable expression-based column names to test that view alteration
        setProperty(PropertyKey.CAIRO_SQL_COLUMN_ALIAS_EXPRESSION_ENABLED, "true");

        assertMemoryLeak(() -> {
            createTable(TABLE1);

            final String query1 = "select ts, k, max(v) as v_max from " + TABLE1 + " where v > 5";
            createView(VIEW1, query1, TABLE1);

            drainWalAndViewQueues();

            // when altering the view then column names must still be valid - the same as for table creation
            final String sql = "CREATE OR REPLACE VIEW " + VIEW1 + " AS (SELECT v * 10 FROM " + TABLE1 + ")";
            assertExceptionNoLeakCheck(sql, sql.indexOf("* 10"), "invalid column name [name=v * 10");
        });
    }

    @Test
    public void testAlterViewReportsErrorsAtTheirPositionInTheStatement() throws Exception {
        assertMemoryLeak(() -> {
            createTableWithRows("x");
            execute("CREATE VIEW v AS (SELECT a FROM x)");
            drainWalAndViewQueues();
            final String[] sqls = {
                    "ALTER VIEW v AS (SELECT a, nope FROM x)",
                    "ALTER VIEW v AS SELECT a, nope FROM x",
                    "ALTER VIEW v AS  (  SELECT a, nope FROM x  )",
                    "CREATE OR REPLACE VIEW v AS (SELECT a, nope FROM x)",
                    "CREATE OR REPLACE VIEW v AS SELECT a, nope FROM x"
            };
            for (String sql : sqls) {
                assertExceptionNoLeakCheck(sql, sql.indexOf("nope"), "Invalid column: nope");
            }
            assertViewDefinition("v", "SELECT a FROM x", "x");
        });
    }

    @Test
    public void testViewColumnNameLengthLimitIsTheSameForEveryViewStatement() throws Exception {
        // A view keeps a column name of up to MAX_SELECT_COLUMN_NAME_LENGTH characters, the safe column name limit of
        // TableUtils.isValidColumnName, whichever statement records it, and every view statement rejects a longer one
        // at the position of its column.
        assertMemoryLeak(() -> {
            createTableWithRows("x");
            final int maxLen = TableUtils.MAX_SELECT_COLUMN_NAME_LENGTH;
            for (int length : new int[]{128, maxLen}) {
                final String name = "c".repeat(length);
                final String viewSql = "SELECT a " + name + " FROM x";
                execute("CREATE VIEW v AS (" + viewSql + ")");
                drainWalAndViewQueues();
                execute("ALTER VIEW v AS (SELECT a * 2 " + name + " FROM x)");
                drainWalAndViewQueues();
                assertViewSelect("SELECT * FROM v", name + "\n2\n4\n");
                execute("CREATE OR REPLACE VIEW v AS (" + viewSql + ")");
                drainWalAndViewQueues();
                assertViewDefinition("v", viewSql, "x");
                assertViewSelect("SELECT * FROM v", name + "\n1\n2\n");
                execute("DROP VIEW v");
                drainWalAndViewQueues();
            }
            final String name = "c".repeat(maxLen + 1);
            final String viewSql = "SELECT a, a " + name + " FROM x";
            final String message = "invalid column name [name=" + name + ", position=1]";
            final String createSql = "CREATE VIEW v AS (" + viewSql + ")";
            assertExceptionNoLeakCheck(createSql, createSql.indexOf("a " + name), message);
            Assert.assertNull(engine.getTableTokenIfExists("v"));
            execute("CREATE VIEW v AS (SELECT a FROM x)");
            drainWalAndViewQueues();
            for (String sql : new String[]{"ALTER VIEW v AS (" + viewSql + ")", "CREATE OR REPLACE " + createSql.substring(7)}) {
                assertExceptionNoLeakCheck(sql, sql.indexOf("a " + name), message);
            }
            assertViewDefinition("v", "SELECT a FROM x", "x");
        });
    }

    @Test
    public void testViewDefinitionCompiledAgainKeepsTheColumnNamesCreateViewKeeps() throws Exception {
        // When the row-expiry policy epoch moves as CREATE VIEW records the view, CREATE VIEW compiles the SELECT once
        // more for the definition the view keeps, and that compile accepts every column name the first one accepts.
        assertMemoryLeak(() -> {
            createTableWithRows("x");
            final String name = "c".repeat(TableUtils.MAX_SELECT_COLUMN_NAME_LENGTH);
            final AtomicBoolean isPublished = new AtomicBoolean();
            final AllowAllSecurityContext securityContext = new AllowAllSecurityContext() {
                @Override
                public void authorizeViewCreate() {
                    if (isPublished.compareAndSet(false, true)) {
                        engine.getMetadataCache().publishExpiryPolicyUpdate();
                    }
                }
            };
            final String viewSql = "SELECT a " + name + " FROM x";
            try (SqlExecutionContext context = new SqlExecutionContextImpl(engine, 1).with(securityContext)) {
                execute("CREATE VIEW v AS (" + viewSql + ")", context);
            }
            Assert.assertTrue(isPublished.get());
            drainWalAndViewQueues();
            assertViewDefinition("v", viewSql, "x");
            assertViewSelect("SELECT * FROM v", name + "\n1\n2\n");
        });
    }

    @Test
    public void testCreateOrReplaceView() throws Exception {
        assertMemoryLeak(() -> {
            createTable(TABLE1);
            createTable(TABLE2);

            final String query1 = "select ts, k, max(v) as v_max from " + TABLE1 + " where v > 5";
            createOrReplaceView(query1, TABLE1);

            assertQueryAndDualPlan(
                    """
                            ts\tk\tv_max
                            1970-01-01T00:01:00.000000Z\tk6\t6
                            1970-01-01T00:01:10.000000Z\tk7\t7
                            1970-01-01T00:01:20.000000Z\tk8\t8
                            """,
                    VIEW1,
                    null,
                    false,
                    false,
                    """
                            QUERY PLAN
                            Async Stream Group By workers: 1
                              segmentKey: ts
                              keys: [ts,k]
                              values: [max(v)]
                              filter: 5<v
                                PageFrame
                                    Row forward scan
                                    Frame forward scan on: table1
                            """,
                    BATCH_PLAN_QUERY1,
                    VIEW1
            );

            assertViewMetadata("{" +
                    "\"columnCount\":3," +
                    "\"columns\":[" +
                    "{\"index\":0,\"name\":\"ts\",\"type\":\"TIMESTAMP\"}," +
                    "{\"index\":1,\"name\":\"k\",\"type\":\"SYMBOL\"}," +
                    "{\"index\":2,\"name\":\"v_max\",\"type\":\"LONG\"}" +
                    "]," +
                    "\"timestampIndex\":-1" +
                    "}");

            final String query2 = "select ts, k, min(v) as v_min from " + TABLE1 + " where v > 6";
            createOrReplaceView(query2, TABLE1);

            assertQueryAndDualPlan(
                    """
                            ts\tk\tv_min
                            1970-01-01T00:01:10.000000Z\tk7\t7
                            1970-01-01T00:01:20.000000Z\tk8\t8
                            """,
                    VIEW1,
                    null,
                    false,
                    false,
                    """
                            QUERY PLAN
                            Async Stream Group By workers: 1
                              segmentKey: ts
                              keys: [ts,k]
                              values: [min(v)]
                              filter: 6<v
                                PageFrame
                                    Row forward scan
                                    Frame forward scan on: table1
                            """,
                    BATCH_PLAN_QUERY2,
                    VIEW1
            );

            assertViewMetadata("{" +
                    "\"columnCount\":3," +
                    "\"columns\":[" +
                    "{\"index\":0,\"name\":\"ts\",\"type\":\"TIMESTAMP\"}," +
                    "{\"index\":1,\"name\":\"k\",\"type\":\"SYMBOL\"}," +
                    "{\"index\":2,\"name\":\"v_min\",\"type\":\"LONG\"}" +
                    "]," +
                    "\"timestampIndex\":-1" +
                    "}");

            final String query3 = "select t1.ts, t2.v from " + TABLE1 + " t1 join " + TABLE2 + " t2 on k where t2.ts > '1970-01-01T00:01:00'";
            createOrReplaceView(query3, TABLE1, TABLE2);

            assertQueryAndDualPlan(
                    """
                            ts\tv
                            1970-01-01T00:01:10.000000Z\t7
                            1970-01-01T00:01:20.000000Z\t8
                            """,
                    VIEW1, null, false, false,
                    """
                            QUERY PLAN
                            SelectedRecord
                                Hash Join Light
                                  condition: t2.k=t1.k
                                  symbolKeyJoin: true
                                    PageFrame
                                        Row forward scan
                                        Frame forward scan on: table1
                                    Hash
                                        PageFrame
                                            Row forward scan
                                            Interval forward scan on: table2
                                              intervals: [("1970-01-01T00:01:00.000001Z","MAX")]
                            """,
                    BATCH_PLAN_QUERY3,
                    VIEW1
            );

            assertViewMetadata("{" +
                    "\"columnCount\":2," +
                    "\"columns\":[" +
                    "{\"index\":0,\"name\":\"ts\",\"type\":\"TIMESTAMP\"}," +
                    "{\"index\":1,\"name\":\"v\",\"type\":\"LONG\"}" +
                    "]," +
                    "\"timestampIndex\":-1" +
                    "}");
        });
    }

    private void assertViewSelect(String sql, String expected) throws Exception {
        assertQuery(sql).noLeakCheck().expectSize().returns(expected);
    }
}
