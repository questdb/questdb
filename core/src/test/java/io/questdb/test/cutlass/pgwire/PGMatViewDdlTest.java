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

package io.questdb.test.cutlass.pgwire;

import io.questdb.cairo.TableToken;
import io.questdb.cairo.mv.MatViewBareNameGuard;
import io.questdb.cairo.mv.MatViewState;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlParser;
import io.questdb.std.str.Path;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;
import org.postgresql.PGConnection;
import org.postgresql.util.PSQLException;
import org.postgresql.util.ServerErrorMessage;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.Statement;
import java.sql.Timestamp;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

/**
 * The materialized view statements of this feature over pg-wire, driven by the PostgreSQL JDBC driver: view ADD and
 * DROP COLUMN, ALTER ... AS, REFRESH ... RESUME, view DROP and CONVERT PARTITION, and SET FORMAT, each prepared once
 * and executed twice, in the simple and the extended protocol. A second execution either repeats the statement or
 * fails the way the same ALTER TABLE does on a table, and the connection stays usable.
 */
public class PGMatViewDdlTest extends BasePGTest {
    // the columns of the view mv, as table_columns() returns them over the connection
    private static final String VIEW_COLUMNS = """
            column[VARCHAR],type[VARCHAR]
            ts,TIMESTAMP
            sym,SYMBOL
            price,DOUBLE
            """;
    private static final String VIEW_ROWS = """
            ts[TIMESTAMP],sym[VARCHAR],price[DOUBLE]
            2024-01-01 00:00:00.0,a,1.0
            2024-01-02 00:00:00.0,a,2.0
            2024-01-03 00:00:00.0,a,3.0
            2024-01-04 00:00:00.0,a,4.0
            """;

    @Test
    public void testCreateWithColumnListExecutedTwice() throws Exception {
        // the prepared CREATE keeps its column list across executions: a DROP in between creates the same view again,
        // and IF NOT EXISTS leaves the existing view alone
        assertWithPgServer(CONN_AWARE_ALL, (connection, _, _, _) -> {
            createBaseAndView();
            final String expectedColumns = """
                    column[VARCHAR],type[VARCHAR],designated[BIT]
                    sym,SYMBOL,false
                    total,DOUBLE,false
                    extra,INT,false
                    ts,TIMESTAMP,true
                    """;
            final String expectedRows = """
                    sym[VARCHAR],total[DOUBLE],extra[INTEGER],ts[TIMESTAMP]
                    a,1.0,null,2024-01-01 00:00:00.0
                    a,2.0,null,2024-01-02 00:00:00.0
                    a,3.0,null,2024-01-03 00:00:00.0
                    a,4.0,null,2024-01-04 00:00:00.0
                    """;
            final String sql = "CREATE MATERIALIZED VIEW lv (sym SYMBOL, total DOUBLE, extra INT, ts TIMESTAMP) AS ("
                    + "SELECT ts, sym, sum(price) AS total FROM base SAMPLE BY 1h)";
            try (PreparedStatement create = connection.prepareStatement(sql)) {
                create.execute();
                drainWalAndMatViewQueues();
                assertQueryResult(connection, "SELECT \"column\", type, designated FROM table_columns('lv')", expectedColumns);
                assertQueryResult(connection, "SELECT * FROM lv ORDER BY ts", expectedRows);
                execute("DROP MATERIALIZED VIEW lv");
                drainWalAndMatViewQueues();
                create.execute();
                drainWalAndMatViewQueues();
                assertQueryResult(connection, "SELECT \"column\", type, designated FROM table_columns('lv')", expectedColumns);
                assertQueryResult(connection, "SELECT * FROM lv ORDER BY ts", expectedRows);
            }
            final String ifNotExists = "CREATE MATERIALIZED VIEW IF NOT EXISTS lv (ts TIMESTAMP, total DOUBLE) AS ("
                    + "SELECT ts, sum(price) AS total FROM base SAMPLE BY 1h)";
            try (PreparedStatement create = connection.prepareStatement(ifNotExists)) {
                create.execute();
                create.execute();
            }
            drainWalAndMatViewQueues();
            assertQueryResult(connection, "SELECT \"column\", type, designated FROM table_columns('lv')", expectedColumns);
        });
    }

    @Test
    public void testAlterAsExecutedTwice() throws Exception {
        assertWithPgServer(CONN_AWARE_ALL, (connection, _, _, _) -> {
            createBaseAndView();
            final String newSql = "SELECT ts, sym, sum(price) * 2 AS price FROM base SAMPLE BY 1h";
            try (PreparedStatement alter = connection.prepareStatement("ALTER MATERIALIZED VIEW mv AS (" + newSql + ")")) {
                alter.execute();
                drainWalAndMatViewQueues();
                alter.execute();
                drainWalAndMatViewQueues();
            }
            assertQueryResult(connection, "SELECT view_status, view_sql FROM materialized_views()",
                    "view_status[VARCHAR],view_sql[VARCHAR]\nvalid," + newSql + '\n');
            // the existing rows stay; the next refresh uses the new SQL
            execute("INSERT INTO base VALUES ('a', 5.0, '2024-01-05T00:10:00.000000Z')");
            drainWalAndMatViewQueues();
            assertQueryResult(connection, "SELECT * FROM mv ORDER BY ts", VIEW_ROWS + "2024-01-05 00:00:00.0,a,10.0\n");
        });
    }

    @Test
    public void testAlterAsExecutedTwiceAcrossPendingDefinition() throws Exception {
        // ALTER ... AS compiles at each execution, so a prepared one executed right after ALTER ... WITH BASE waits until
        // the view's WAL applies the base change, and reads the new base table; its second execution waits for its
        // first one's definition event the same way.
        assertWithPgServer(CONN_AWARE_ALL, (connection, _, _, _) -> {
            createBaseAndView();
            execute("CREATE TABLE base2 (sym SYMBOL, price DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO base2 VALUES ('b', 7.0, '2024-01-06T00:10:00.000000Z')");
            drainWalQueue();
            execute("ALTER MATERIALIZED VIEW mv WITH BASE base2 AS (SELECT ts, sym, sum(price) AS price FROM base2 SAMPLE BY 1h)");
            final MatViewState state = engine.getMatViewStateStore().getViewState(engine.verifyTableName("mv"));
            final String maxSql = "SELECT ts, sym, max(price) AS price FROM base2 SAMPLE BY 1h";
            final AtomicInteger waitCount = new AtomicInteger();
            try (PreparedStatement alter = connection.prepareStatement("ALTER MATERIALIZED VIEW mv AS (" + maxSql + ")")) {
                for (int i = 0; i < 2; i++) {
                    armSeamDrain(state, waitCount);
                    alter.execute();
                    Assert.assertEquals(i + 1, waitCount.get());
                }
            } finally {
                state.setOnDefinitionWaitForTesting(null);
            }
            drainWalAndMatViewQueues();
            assertQueryResult(connection, "SELECT view_status, base_table_name, view_sql FROM materialized_views()",
                    "view_status[VARCHAR],base_table_name[VARCHAR],view_sql[VARCHAR]\ninvalid,base2," + maxSql + '\n');
            execute("REFRESH MATERIALIZED VIEW mv RESUME SKIP BACKLOG");
            drainWalAndMatViewQueues();
            // the bucket takes the maximum price, 9.0, not the sum, 12.0
            execute("INSERT INTO base2 VALUES ('b', 3.0, '2024-01-07T00:10:00.000000Z'), ('b', 9.0, '2024-01-07T00:20:00.000000Z')");
            drainWalAndMatViewQueues();
            assertQueryResult(connection, "SELECT view_status FROM materialized_views()", "view_status[VARCHAR]\nvalid\n");
            assertQueryResult(connection, "SELECT * FROM mv ORDER BY ts", VIEW_ROWS + "2024-01-07 00:00:00.0,b,9.0\n");
        });
    }

    @Test
    public void testAddColumnReExecutedAfterAlterAsChangedTypeInvalidatesAtRefresh() throws Exception {
        // A prepared ADD COLUMN compiled while the view's SQL did not produce the column executes again after ALTER
        // ... AS made the SQL produce it as a BOOLEAN, which has no cast to the column's DOUBLE. A fresh compile refuses
        // the statement. pg-wire re-runs the statement it compiled, which skips ADD COLUMN's cast check; refresh
        // then decides, as for a later base ALTER COLUMN TYPE (design section 4): the view goes invalid with the cast
        // error, keeps its rows, and its WAL keeps applying.
        assertWithPgServer(Mode.EXTENDED, true, -1, (connection, _, _, _) -> {
            createBaseAndView();
            final String addSql = "ALTER MATERIALIZED VIEW mv ADD COLUMN flag DOUBLE";
            try (PreparedStatement add = connection.prepareStatement(addSql)) {
                add.execute();
                drainWalAndMatViewQueues();
                execute("ALTER MATERIALIZED VIEW mv DROP COLUMN flag");
                execute("ALTER MATERIALIZED VIEW mv AS (SELECT ts, sym, sum(price) AS price, sum(price) > 2.5 AS flag FROM base SAMPLE BY 1h)");
                drainWalAndMatViewQueues();
                assertQueryResult(connection, "SELECT view_status, ignored_query_columns FROM materialized_views()",
                        "view_status[VARCHAR],ignored_query_columns[VARCHAR]\nvalid,flag\n");
                assertQueryResult(connection, "SELECT * FROM mv ORDER BY ts", VIEW_ROWS);
                TestUtils.assertEquals("inconvertible types: BOOLEAN -> DOUBLE [from=flag, to=flag]", freshError(connection, addSql).getMessage());
                add.execute();
                drainWalAndMatViewQueues();
            }
            assertQueryResult(connection, "SELECT \"column\", type FROM table_columns('mv')", """
                    column[VARCHAR],type[VARCHAR]
                    ts,TIMESTAMP
                    sym,SYMBOL
                    price,DOUBLE
                    flag,DOUBLE
                    """);
            execute("INSERT INTO base VALUES ('a', 5.0, '2024-01-05T00:10:00.000000Z')");
            drainWalAndMatViewQueues();
            assertQueryResult(connection, "SELECT view_status, invalidation_reason, suspended FROM materialized_views() JOIN wal_tables() ON view_name = name",
                    "view_status[VARCHAR],invalidation_reason[VARCHAR],suspended[BIT]\ninvalid,[-1]: inconvertible types: BOOLEAN -> DOUBLE [from=flag, to=flag],false\n");
            assertQueryResult(connection, "SELECT * FROM mv ORDER BY ts", """
                    ts[TIMESTAMP],sym[VARCHAR],price[DOUBLE],flag[DOUBLE]
                    2024-01-01 00:00:00.0,a,1.0,null
                    2024-01-02 00:00:00.0,a,2.0,null
                    2024-01-03 00:00:00.0,a,3.0,null
                    2024-01-04 00:00:00.0,a,4.0,null
                    """);
        });
    }

    @Test
    public void testAlterAsReExecutedAfterViewColumnChangeRefused() throws Exception {
        // ALTER ... AS executes when pg-wire compiles it, so a prepared one compiles again at each execution: after
        // the view replaced the column at the SQL column's position, it fails as a fresh compile does, and writes
        // nothing.
        assertWithPgServer(CONN_AWARE_ALL, (connection, _, _, _) -> {
            createBaseAndView();
            execute("ALTER MATERIALIZED VIEW mv ADD COLUMN extra DOUBLE");
            drainWalAndMatViewQueues();
            final String newSql = "SELECT ts, sym, sum(price) AS price, max(price) AS extra FROM base SAMPLE BY 1h";
            final String alterSql = "ALTER MATERIALIZED VIEW mv AS (" + newSql + ")";
            try (PreparedStatement alter = connection.prepareStatement(alterSql)) {
                alter.execute();
                drainWalAndMatViewQueues();
                execute("ALTER MATERIALIZED VIEW mv DROP COLUMN extra");
                execute("ALTER MATERIALIZED VIEW mv ADD COLUMN note INT");
                drainWalAndMatViewQueues();
                final long viewSeqTxn = viewSeqTxn();
                final ServerErrorMessage expected = freshError(connection, alterSql);
                TestUtils.assertContains(expected.getMessage(), "materialized view column does not match the query column at the same position");
                try {
                    alter.execute();
                    Assert.fail("the prepared ALTER ... AS must fail as a fresh compile does");
                } catch (PSQLException e) {
                    Assert.assertNotNull(e.getServerErrorMessage());
                    TestUtils.assertEquals(expected.getMessage(), e.getServerErrorMessage().getMessage());
                    Assert.assertEquals(expected.getPosition(), e.getServerErrorMessage().getPosition());
                }
                drainWalAndMatViewQueues();
                Assert.assertEquals(viewSeqTxn, viewSeqTxn());
            }
            assertQueryResult(connection, "SELECT view_status, view_sql, suspended FROM materialized_views() JOIN wal_tables() ON view_name = name",
                    "view_status[VARCHAR],view_sql[VARCHAR],suspended[BIT]\nvalid," + newSql + ",false\n");
            execute("INSERT INTO base VALUES ('a', 5.0, '2024-01-05T00:10:00.000000Z')");
            drainWalAndMatViewQueues();
            assertQueryResult(connection, "SELECT * FROM mv ORDER BY ts", """
                    ts[TIMESTAMP],sym[VARCHAR],price[DOUBLE],note[INTEGER]
                    2024-01-01 00:00:00.0,a,1.0,null
                    2024-01-02 00:00:00.0,a,2.0,null
                    2024-01-03 00:00:00.0,a,3.0,null
                    2024-01-04 00:00:00.0,a,4.0,null
                    2024-01-05 00:00:00.0,a,5.0,null
                    """);
        });
    }

    @Test
    public void testAlterWithBaseReExecutedAfterNewBaseGainsExpiryPolicyRefused() throws Exception {
        // A materialized view cannot read a view that has an EXPIRE ROWS policy (#7263 rule 5). A prepared ALTER ...
        // WITH BASE onto a view compiles again at each execution, so once that view has a policy it fails as a
        // fresh compile does, and the view keeps its base.
        assertWithPgServer(CONN_AWARE_ALL, (connection, _, _, _) -> {
            createBaseAndView();
            execute("CREATE TABLE base2 (sym SYMBOL, price DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO base2 VALUES ('b', 7.0, '2024-01-06T00:10:00.000000Z')");
            drainWalQueue();
            execute("CREATE MATERIALIZED VIEW mv2 AS (SELECT ts, sym, sum(price) AS price FROM base2 SAMPLE BY 1h) PARTITION BY DAY");
            drainWalAndMatViewQueues();
            final String viewSql = "SELECT ts, sym, sum(price) AS price FROM base SAMPLE BY 1h";
            final String alterSql = "ALTER MATERIALIZED VIEW mv WITH BASE mv2 AS (SELECT ts, sym, sum(price) AS price FROM mv2 SAMPLE BY 1h)";
            try (PreparedStatement alter = connection.prepareStatement(alterSql)) {
                alter.execute();
                drainWalAndMatViewQueues();
                assertQueryResult(connection, "SELECT base_table_name FROM materialized_views() WHERE view_name = 'mv'",
                        "base_table_name[VARCHAR]\nmv2\n");
                // a base change leaves the view invalid until RESUME SKIP BACKLOG positions it on the new base
                execute("ALTER MATERIALIZED VIEW mv WITH BASE base AS (" + viewSql + ")");
                drainWalAndMatViewQueues();
                execute("REFRESH MATERIALIZED VIEW mv RESUME SKIP BACKLOG");
                execute("ALTER MATERIALIZED VIEW mv2 SET EXPIRE ROWS WHEN price < 0.0");
                drainWalAndMatViewQueues();
                assertQueryResult(connection, "SELECT view_status, base_table_name FROM materialized_views() WHERE view_name = 'mv'",
                        "view_status[VARCHAR],base_table_name[VARCHAR]\nvalid,base\n");
                final long viewSeqTxn = viewSeqTxn();
                final ServerErrorMessage expected = freshError(connection, alterSql);
                TestUtils.assertContains(expected.getMessage(), "EXPIRE ROWS");
                try {
                    alter.execute();
                    Assert.fail("the prepared ALTER ... WITH BASE must fail as a fresh compile does");
                } catch (PSQLException e) {
                    Assert.assertNotNull(e.getServerErrorMessage());
                    TestUtils.assertEquals(expected.getMessage(), e.getServerErrorMessage().getMessage());
                }
                drainWalAndMatViewQueues();
                Assert.assertEquals(viewSeqTxn, viewSeqTxn());
            }
            assertQueryResult(connection, "SELECT view_status, base_table_name, view_sql, suspended FROM materialized_views() JOIN wal_tables() ON view_name = name WHERE view_name = 'mv'",
                    "view_status[VARCHAR],base_table_name[VARCHAR],view_sql[VARCHAR],suspended[BIT]\nvalid,base," + viewSql + ",false\n");
            execute("INSERT INTO base VALUES ('a', 5.0, '2024-01-05T00:10:00.000000Z')");
            drainWalAndMatViewQueues();
            assertQueryResult(connection, "SELECT * FROM mv WHERE ts >= '2024-01-05' ORDER BY ts", """
                    ts[TIMESTAMP],sym[VARCHAR],price[DOUBLE]
                    2024-01-05 00:00:00.0,a,5.0
                    """);
        });
    }

    @Test
    public void testColumnDdlDescribedWithoutExecutionKeepsMapping() throws Exception {
        // pgjdbc's PreparedStatement.getMetaData() sends Parse and Describe, which compile the statement, and no Execute.
        // A view column change described so leaves the mapping and the view's columns as they are, also through an
        // incremental refresh; executed, it publishes its mapping, and a FULL refresh agrees. With the server-side
        // statement that a prepare threshold of -1 makes, and with the unnamed one of the default threshold.
        for (int prepareThreshold : new int[]{-1, -2}) {
            assertWithPgServer(Mode.EXTENDED, true, prepareThreshold, (connection, _, _, _) -> {
                createBaseAndView();
                assertColumnDdlDescribedWithoutExecution(connection, "mv", "ADD COLUMN extra INT", "", "", "extra", "", VIEW_COLUMNS, VIEW_COLUMNS + "extra,INT\n");
                execute("CREATE MATERIALIZED VIEW mv_drop AS (SELECT ts, sym, sum(price) AS price FROM base SAMPLE BY 1h) PARTITION BY DAY");
                drainWalAndMatViewQueues();
                assertColumnDdlDescribedWithoutExecution(connection, "mv_drop", "DROP COLUMN price", "", "", "", "price", VIEW_COLUMNS, """
                        column[VARCHAR],type[VARCHAR]
                        ts,TIMESTAMP
                        sym,SYMBOL
                        """);
                // the view's SQL produces hi, which the view drops; the refresh after builds the copier for the view's
                // new columns
                execute("CREATE MATERIALIZED VIEW mv_hi AS (SELECT ts, sym, sum(price) AS price, max(price) AS hi FROM base SAMPLE BY 1h) PARTITION BY DAY");
                drainWalAndMatViewQueues();
                execute("ALTER MATERIALIZED VIEW mv_hi DROP COLUMN hi");
                drainWalAndMatViewQueues();
                execute("INSERT INTO base VALUES ('a', 5.0, '2024-01-05T00:10:00.000000Z')");
                drainWalAndMatViewQueues();
                // the SQL's hi maps to the column again
                assertColumnDdlDescribedWithoutExecution(connection, "mv_hi", "ADD COLUMN hi DOUBLE", "", "hi", "", "", VIEW_COLUMNS, VIEW_COLUMNS + "hi,DOUBLE\n");
            });
        }
    }

    @Test
    public void testColumnDdlExecutedTwiceExtended() throws Exception {
        // A re-executed prepared ADD COLUMN reaches the WAL writer, which refuses the existing column; a re-executed
        // DROP COLUMN reaches it the same way. ALTER TABLE on a WAL table behaves the same.
        assertWithPgServer(Mode.EXTENDED, true, -1, (connection, _, _, _) -> assertColumnDdlExecutedTwice(
                connection,
                "duplicate column [name=extra]",
                "cannot remove, column does not exist [table=mv, column=extra]"
        ));
    }

    @Test
    public void testColumnDdlExecutedTwiceSimple() throws Exception {
        // The simple protocol compiles each execution again, which refuses the existing or missing column.
        assertWithPgServer(Mode.SIMPLE, false, -1, (connection, _, _, _) -> assertColumnDdlExecutedTwice(
                connection,
                "column 'extra' already exists",
                "Invalid column: extra"
        ));
    }

    @Test
    public void testColumnDdlPreparedBeforeEitherExecutes() throws Exception {
        // Two view column changes prepared and described before either executes map the view's columns as each change
        // applies to them: the second change counts the first one's column.
        assertWithPgServer(Mode.EXTENDED, true, -1, (connection, _, _, _) -> {
            createBaseAndView();
            try (
                    PreparedStatement addX = connection.prepareStatement("ALTER MATERIALIZED VIEW mv ADD COLUMN x INT");
                    PreparedStatement addY = connection.prepareStatement("ALTER MATERIALIZED VIEW mv ADD COLUMN y INT")
            ) {
                addX.getMetaData();
                addY.getMetaData();
                assertMapping("mv", "", "");
                addX.execute();
                assertMapping("mv", "x", "");
                addY.execute();
                assertMapping("mv", "x,y", "");
            }
            drainWalAndMatViewQueues();
            assertQueryResult(connection, "SELECT \"column\", type FROM table_columns('mv')", VIEW_COLUMNS + "x,INT\ny,INT\n");
            execute("REFRESH MATERIALIZED VIEW mv FULL");
            drainWalAndMatViewQueues();
            assertMapping("mv", "x,y", "");
        });
    }

    @Test
    public void testConvertPartitionWhereReBound() throws Exception {
        // The prepared CONVERT PARTITION WHERE converts by the value bound at each execution, and a second execution
        // over a partition already in the format is a no-op.
        assertWithPgServer(CONN_AWARE_ALL, (connection, _, _, _) -> {
            createBaseAndView();
            try (PreparedStatement convert = connection.prepareStatement("ALTER MATERIALIZED VIEW mv CONVERT PARTITION TO PARQUET WHERE ts < ?")) {
                convert.setTimestamp(1, Timestamp.valueOf("2024-01-02 00:00:00"));
                convert.execute();
                drainWalAndMatViewQueues();
                assertQueryResult(connection, "SELECT name, isParquet FROM table_partitions('mv') ORDER BY name", """
                        name[VARCHAR],isParquet[BIT]
                        2024-01-01,true
                        2024-01-02,false
                        2024-01-03,false
                        2024-01-04,false
                        """);
                convert.setTimestamp(1, Timestamp.valueOf("2024-01-03 00:00:00"));
                convert.execute();
                drainWalAndMatViewQueues();
            }
            assertQueryResult(connection, "SELECT name, isParquet FROM table_partitions('mv') ORDER BY name", """
                    name[VARCHAR],isParquet[BIT]
                    2024-01-01,true
                    2024-01-02,true
                    2024-01-03,false
                    2024-01-04,false
                    """);
            assertQueryResult(connection, "SELECT * FROM mv ORDER BY ts", VIEW_ROWS);
            assertQueryResult(connection, "SELECT view_status, suspended FROM materialized_views() JOIN wal_tables() ON view_name = name",
                    "view_status[VARCHAR],suspended[BIT]\nvalid,false\n");
        });
    }

    @Test
    public void testDropPartitionListExecutedTwice() throws Exception {
        // The second execution names a partition the view no longer has; the view's WAL applies it as a no-op.
        assertWithPgServer(CONN_AWARE_ALL, (connection, _, _, _) -> {
            createBaseAndView();
            try (PreparedStatement drop = connection.prepareStatement("ALTER MATERIALIZED VIEW mv DROP PARTITION LIST '2024-01-01'")) {
                drop.execute();
                drainWalAndMatViewQueues();
                drop.execute();
                drainWalAndMatViewQueues();
            }
            assertQueryResult(connection, "SELECT * FROM mv ORDER BY ts", """
                    ts[TIMESTAMP],sym[VARCHAR],price[DOUBLE]
                    2024-01-02 00:00:00.0,a,2.0
                    2024-01-03 00:00:00.0,a,3.0
                    2024-01-04 00:00:00.0,a,4.0
                    """);
            assertQueryResult(connection, "SELECT view_status, suspended FROM materialized_views() JOIN wal_tables() ON view_name = name",
                    "view_status[VARCHAR],suspended[BIT]\nvalid,false\n");
        });
    }

    @Test
    public void testDropPartitionWhereReBound() throws Exception {
        // The prepared DROP PARTITION WHERE drops by the value bound at each execution.
        assertWithPgServer(CONN_AWARE_EXTENDED, (connection, _, _, _) -> {
            createBaseAndView();
            try (PreparedStatement drop = connection.prepareStatement("ALTER MATERIALIZED VIEW mv DROP PARTITION WHERE ts < ?")) {
                drop.setTimestamp(1, Timestamp.valueOf("2024-01-03 00:00:00"));
                drop.execute();
                drainWalAndMatViewQueues();
                assertQueryResult(connection, "SELECT * FROM mv ORDER BY ts", """
                        ts[TIMESTAMP],sym[VARCHAR],price[DOUBLE]
                        2024-01-03 00:00:00.0,a,3.0
                        2024-01-04 00:00:00.0,a,4.0
                        """);
                drop.setTimestamp(1, Timestamp.valueOf("2024-01-04 00:00:00"));
                drop.execute();
                drainWalAndMatViewQueues();
            }
            assertQueryResult(connection, "SELECT * FROM mv ORDER BY ts", """
                    ts[TIMESTAMP],sym[VARCHAR],price[DOUBLE]
                    2024-01-04 00:00:00.0,a,4.0
                    """);
        });
    }

    @Test
    public void testPassthroughAlterAsTransformedTimestampRefusedAtEachExecution() throws Exception {
        // A non-aggregating view's designated timestamp must be the base table's designated timestamp as it is, so
        // ALTER ... AS refuses a shifted one. A prepared one compiles again at each execution, so it fails each time as
        // a fresh compile does, writes nothing, and the view keeps refreshing with its SQL.
        assertWithPgServer(CONN_AWARE_ALL, (connection, _, _, _) -> {
            execute("CREATE TABLE base (ts TIMESTAMP, sym SYMBOL, price DOUBLE) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO base VALUES ('2024-01-01T10:00:00.000000Z', 'a', 1.0), ('2024-01-01T11:00:00.000000Z', 'b', 2.0)");
            drainWalQueue();
            final String viewSql = "SELECT ts, sym, price FROM base";
            execute("CREATE MATERIALIZED VIEW mv AS (" + viewSql + ") PARTITION BY DAY");
            drainWalAndMatViewQueues();
            final long viewSeqTxn = viewSeqTxn();
            final String alterSql = "ALTER MATERIALIZED VIEW mv AS (SELECT dateadd('m', 15, ts) AS ts, sym, price FROM base)";
            final ServerErrorMessage expected = freshError(connection, alterSql);
            TestUtils.assertEquals(
                    "passthrough materialized view timestamp must reference the base table designated timestamp without transformation",
                    expected.getMessage()
            );
            // the position the server reports counts from 1
            Assert.assertEquals(alterSql.indexOf("dateadd") + 1, expected.getPosition());
            try (PreparedStatement alter = connection.prepareStatement(alterSql)) {
                for (int i = 0; i < 2; i++) {
                    try {
                        alter.execute();
                        Assert.fail("the prepared ALTER ... AS must fail as a fresh compile does");
                    } catch (PSQLException e) {
                        Assert.assertNotNull(e.getServerErrorMessage());
                        TestUtils.assertEquals(expected.getMessage(), e.getServerErrorMessage().getMessage());
                        Assert.assertEquals(expected.getPosition(), e.getServerErrorMessage().getPosition());
                    }
                }
            }
            drainWalAndMatViewQueues();
            Assert.assertEquals(viewSeqTxn, viewSeqTxn());
            assertQueryResult(connection, "SELECT view_status, view_sql, suspended FROM materialized_views() JOIN wal_tables() ON view_name = name",
                    "view_status[VARCHAR],view_sql[VARCHAR],suspended[BIT]\nvalid," + viewSql + ",false\n");
            execute("INSERT INTO base VALUES ('2024-01-01T12:00:00.000000Z', 'c', 3.0)");
            drainWalAndMatViewQueues();
            assertQueryResult(connection, "SELECT * FROM mv ORDER BY ts", """
                    ts[TIMESTAMP],sym[VARCHAR],price[DOUBLE]
                    2024-01-01 10:00:00.0,a,1.0
                    2024-01-01 11:00:00.0,b,2.0
                    2024-01-01 12:00:00.0,c,3.0
                    """);
        });
    }

    @Test
    public void testPositionalAlterAsRefusedAtEachExecution() throws Exception {
        // An unaliased reference to a column name longer than 64 characters makes the SQL copy by position, so ALTER
        // ... AS refuses one that moves a view column. A prepared one compiles again at each execution, so it fails
        // each time as a fresh compile does, and writes nothing.
        final String longName = "long_col_" + "y".repeat(56);
        assertWithPgServer(CONN_AWARE_ALL, (connection, _, _, _) -> {
            execute("CREATE TABLE base (ts TIMESTAMP, " + longName + " SYMBOL, price DOUBLE) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO base VALUES ('2024-01-01T00:10:00.000000Z', 'a', 1.0), ('2024-01-01T00:20:00.000000Z', 'a', 9.0)");
            drainWalQueue();
            final String viewSql = "SELECT ts, " + longName + ", max(price) AS mx, min(price) AS mn FROM base SAMPLE BY 1h";
            execute("CREATE MATERIALIZED VIEW mv AS (" + viewSql + ") PARTITION BY DAY");
            drainWalAndMatViewQueues();
            final long viewSeqTxn = viewSeqTxn();
            final String alterSql = "ALTER MATERIALIZED VIEW mv AS (SELECT ts, " + longName + ", min(price) AS mn, max(price) AS mx FROM base SAMPLE BY 1h)";
            final ServerErrorMessage expected = freshError(connection, alterSql);
            TestUtils.assertEquals(
                    "materialized view column does not match the query column at the same position [view column=mx, query column=mn]; "
                            + "the query relies on generated column names, so refresh copies its columns by position: "
                            + "keep each view column at its position, or give the query's columns explicit names",
                    expected.getMessage()
            );
            // the position the server reports counts from 1
            Assert.assertEquals(alterSql.indexOf("min(price)") + 1, expected.getPosition());
            try (PreparedStatement alter = connection.prepareStatement(alterSql)) {
                for (int i = 0; i < 2; i++) {
                    try {
                        alter.execute();
                        Assert.fail("the prepared ALTER ... AS must fail as a fresh compile does");
                    } catch (PSQLException e) {
                        Assert.assertNotNull(e.getServerErrorMessage());
                        TestUtils.assertEquals(expected.getMessage(), e.getServerErrorMessage().getMessage());
                        Assert.assertEquals(expected.getPosition(), e.getServerErrorMessage().getPosition());
                    }
                }
            }
            drainWalAndMatViewQueues();
            Assert.assertEquals(viewSeqTxn, viewSeqTxn());
            assertQueryResult(connection, "SELECT view_status, view_sql, suspended FROM materialized_views() JOIN wal_tables() ON view_name = name",
                    "view_status[VARCHAR],view_sql[VARCHAR],suspended[BIT]\nvalid," + viewSql + ",false\n");
            execute("INSERT INTO base VALUES ('2024-01-01T01:10:00.000000Z', 'a', 2.0), ('2024-01-01T01:20:00.000000Z', 'a', 6.0)");
            drainWalAndMatViewQueues();
            assertQueryResult(connection, "SELECT ts, mx, mn FROM mv ORDER BY ts", """
                    ts[TIMESTAMP],mx[DOUBLE],mn[DOUBLE]
                    2024-01-01 00:00:00.0,9.0,1.0
                    2024-01-01 01:00:00.0,6.0,2.0
                    """);
        });
    }

    @Test
    public void testPreparedColumnDdlReExecutedUpdatesMapping() throws Exception {
        // The server keeps the statement a server-side prepared view column change compiled, and executes it again
        // without a compile; each execution publishes its mapping, for the view's columns as the change applies to them.
        assertWithPgServer(Mode.EXTENDED, true, -1, (connection, _, _, _) -> {
            createBaseAndView();
            execute("ALTER MATERIALIZED VIEW mv ADD COLUMN extra DOUBLE");
            drainWalAndMatViewQueues();
            assertMapping("mv", "extra", "");
            try (PreparedStatement drop = connection.prepareStatement("ALTER MATERIALIZED VIEW mv DROP COLUMN extra")) {
                drop.execute();
                assertMapping("mv", "", "");
                drainWalAndMatViewQueues();
                execute("ALTER MATERIALIZED VIEW mv ADD COLUMN extra DOUBLE");
                assertMapping("mv", "extra", "");
                drainWalAndMatViewQueues();
                drop.execute();
                assertMapping("mv", "", "");
                drainWalAndMatViewQueues();
            }
            try (PreparedStatement add = connection.prepareStatement("ALTER MATERIALIZED VIEW mv ADD COLUMN note INT")) {
                add.execute();
                assertMapping("mv", "note", "");
                drainWalAndMatViewQueues();
                execute("ALTER MATERIALIZED VIEW mv DROP COLUMN note");
                assertMapping("mv", "", "");
                drainWalAndMatViewQueues();
                add.execute();
                assertMapping("mv", "note", "");
                drainWalAndMatViewQueues();
            }
            assertQueryResult(connection, "SELECT \"column\", type FROM table_columns('mv')", VIEW_COLUMNS + "note,INT\n");
            execute("REFRESH MATERIALIZED VIEW mv FULL");
            drainWalAndMatViewQueues();
            assertMapping("mv", "note", "");
        });
    }

    @Test
    public void testRangeExecutedTwiceAcrossSuspendedPendingDefinition() throws Exception {
        // REFRESH ... RANGE compiles at each execution: a prepared one refuses while the definition event of an ALTER ...
        // AS waits in the suspended view WAL, writes nothing, and, executed again once RESUME WAL let the event apply,
        // recomputes its range with the new SQL.
        assertWithPgServer(CONN_AWARE_ALL, (connection, _, _, _) -> {
            createBaseAndView();
            execute("ALTER MATERIALIZED VIEW mv AS (SELECT ts, sym, sum(price) * 10 AS price FROM base SAMPLE BY 1h)");
            execute("ALTER MATERIALIZED VIEW mv SUSPEND WAL");
            final long viewSeqTxn = viewSeqTxn();
            final String rangeSql = "REFRESH MATERIALIZED VIEW mv RANGE FROM '2024-01-01T00:00:00.000000Z' TO '2024-01-02T23:59:59.999999Z'";
            try (PreparedStatement range = connection.prepareStatement(rangeSql)) {
                try {
                    range.execute();
                    Assert.fail("RANGE must refuse while the definition waits in the suspended view WAL");
                } catch (PSQLException e) {
                    final ServerErrorMessage error = e.getServerErrorMessage();
                    Assert.assertNotNull(error);
                    TestUtils.assertEquals(
                            "materialized view WAL is suspended with an earlier ALTER MATERIALIZED VIEW ... AS not applied, run ALTER MATERIALIZED VIEW mv RESUME WAL first",
                            error.getMessage()
                    );
                    // the server counts positions from 1
                    Assert.assertEquals("REFRESH MATERIALIZED VIEW ".length() + 1, error.getPosition());
                }
                Assert.assertEquals(viewSeqTxn, viewSeqTxn());
                Assert.assertTrue(engine.getMatViewStateStore().isRefreshQueueEmpty());
                execute("ALTER MATERIALIZED VIEW mv RESUME WAL");
                drainWalAndMatViewQueues();
                range.execute();
                drainWalAndMatViewQueues();
            }
            assertQueryResult(connection, "SELECT * FROM mv ORDER BY ts", """
                    ts[TIMESTAMP],sym[VARCHAR],price[DOUBLE]
                    2024-01-01 00:00:00.0,a,10.0
                    2024-01-02 00:00:00.0,a,20.0
                    2024-01-03 00:00:00.0,a,3.0
                    2024-01-04 00:00:00.0,a,4.0
                    """);
        });
    }

    @Test
    public void testRangeRefreshRefusesBindVariables() throws Exception {
        // REFRESH ... RANGE takes timestamp literals only, as before this feature.
        assertWithPgServer(CONN_AWARE_EXTENDED, (connection, _, _, _) -> {
            createBaseAndView();
            try (PreparedStatement range = connection.prepareStatement("REFRESH MATERIALIZED VIEW mv RANGE FROM ? TO ?")) {
                range.setTimestamp(1, Timestamp.valueOf("2024-01-01 00:00:00"));
                range.setTimestamp(2, Timestamp.valueOf("2024-01-05 00:00:00"));
                range.execute();
                Assert.fail("RANGE must refuse bind variables");
            } catch (PSQLException e) {
                TestUtils.assertContains(e.getMessage(), "invalid FROM timestamp value");
            }
            assertQueryResult(connection, "SELECT * FROM mv ORDER BY ts", VIEW_ROWS);
        });
    }

    @Test
    public void testResumeCancelledWhileWaitingForViewWal() throws Exception {
        // A PostgreSQL CancelRequest stops RESUME while it waits for the view's own WAL to apply: RESUME writes nothing,
        // leaves the view invalid and its latch free, and the connection stays usable. Run again once the WAL has
        // applied, RESUME catches the view up.
        assertWithPgServer(Mode.EXTENDED, true, -1, (connection, _, _, _) -> {
            createBaseAndView();
            final TableToken viewToken = engine.verifyTableName("mv");
            engine.getMatViewStateStore().enqueueInvalidate(viewToken, "test invalidation");
            drainWalAndMatViewQueues();
            execute("INSERT INTO base VALUES ('a', 5.0, '2024-01-05T00:10:00.000000Z')");
            drainWalQueue();
            // a view WAL transaction that RESUME waits for
            execute("ALTER MATERIALIZED VIEW mv ADD COLUMN extra DOUBLE");
            final long viewSeqTxn = viewSeqTxn();
            final MatViewState state = engine.getMatViewStateStore().getViewState(viewToken);
            final CountDownLatch isWaiting = new CountDownLatch(1);
            final CountDownLatch isCancelSent = new CountDownLatch(1);
            final AtomicBoolean isFirstWait = new AtomicBoolean(true);
            final AtomicBoolean isCancelled = new AtomicBoolean();
            // the first wait round holds RESUME until the cancel request has gone out
            state.setOnResumeWalWaitForTesting(() -> {
                if (isFirstWait.compareAndSet(true, false)) {
                    isWaiting.countDown();
                    try {
                        Assert.assertTrue(isCancelSent.await(30, TimeUnit.SECONDS));
                    } catch (InterruptedException e) {
                        throw new RuntimeException(e);
                    }
                }
            });
            final Thread canceller = new Thread(() -> {
                try {
                    if (isWaiting.await(30, TimeUnit.SECONDS)) {
                        ((PGConnection) connection).cancelQuery();
                        isCancelled.set(true);
                    }
                } catch (Throwable th) {
                    LOG.error().$("cancellation failed [error=").$(th).I$();
                } finally {
                    isCancelSent.countDown();
                }
            }, "pg-canceller");
            canceller.start();
            try (Statement statement = connection.createStatement()) {
                statement.execute("REFRESH MATERIALIZED VIEW mv RESUME");
                Assert.fail("RESUME must stop when cancelled");
            } catch (PSQLException e) {
                TestUtils.assertContains(e.getMessage(), "cancelled by user");
            } finally {
                canceller.join();
                state.setOnResumeWalWaitForTesting(null);
            }
            Assert.assertTrue(isCancelled.get());
            Assert.assertFalse(state.isLocked());
            Assert.assertEquals(viewSeqTxn, viewSeqTxn());
            drainWalAndMatViewQueues();
            assertQueryResult(connection, "SELECT view_status, invalidation_reason FROM materialized_views()",
                    "view_status[VARCHAR],invalidation_reason[VARCHAR]\ninvalid,test invalidation\n");

            try (Statement statement = connection.createStatement()) {
                statement.execute("REFRESH MATERIALIZED VIEW mv RESUME");
            }
            drainWalAndMatViewQueues();
            assertQueryResult(connection, "SELECT view_status, invalidation_reason FROM materialized_views()",
                    "view_status[VARCHAR],invalidation_reason[VARCHAR]\nvalid,null\n");
            assertQueryResult(connection, "SELECT * FROM mv ORDER BY ts", """
                    ts[TIMESTAMP],sym[VARCHAR],price[DOUBLE],extra[DOUBLE]
                    2024-01-01 00:00:00.0,a,1.0,null
                    2024-01-02 00:00:00.0,a,2.0,null
                    2024-01-03 00:00:00.0,a,3.0,null
                    2024-01-04 00:00:00.0,a,4.0,null
                    2024-01-05 00:00:00.0,a,5.0,null
                    """);
        });
    }

    @Test
    public void testResumeRefusedForSwitchedBareNameTwice() throws Exception {
        // An older view calls count without parentheses, and its base gains a column named count while the view is
        // invalid. A prepared RESUME refuses on the switch at each execution, as a fresh compile does, and writes
        // nothing; once ALTER ... AS calls count(), the same prepared RESUME makes the view valid.
        assertWithPgServer(CONN_AWARE_ALL, (connection, _, _, _) -> {
            execute("CREATE TABLE base (sym SYMBOL, price DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
            execute("INSERT INTO base VALUES ('a', 1.0, '2024-01-01T00:10:00.000000Z'), ('b', 2.0, '2024-01-01T01:10:00.000000Z')");
            drainWalQueue();
            SqlParser.setMatViewExplicitNamesCheckSkipped(true);
            try {
                execute("CREATE MATERIALIZED VIEW mv AS (SELECT ts, sym, count, last(price) AS price FROM base SAMPLE BY 1h) PARTITION BY DAY");
            } finally {
                SqlParser.setMatViewExplicitNamesCheckSkipped(false);
            }
            drainWalAndMatViewQueues();
            engine.getMatViewStateStore().enqueueInvalidate(engine.verifyTableName("mv"), "test invalidation");
            drainWalAndMatViewQueues();
            execute("ALTER TABLE base ADD COLUMN count LONG");
            drainWalAndMatViewQueues();
            final long viewSeqTxn = viewSeqTxn();
            final String resumeSql = "REFRESH MATERIALIZED VIEW mv RESUME";
            final String refusal = "materialized view SQL reads a bare name whose meaning a base column change switched, fix it with ALTER "
                    + "MATERIALIZED VIEW ... AS first [view=mv, error=" + MatViewBareNameGuard.invalidationReason("count") + ']';
            final String rows = """
                    ts[TIMESTAMP],sym[VARCHAR],count[BIGINT],price[DOUBLE]
                    2024-01-01 00:00:00.0,a,1,1.0
                    2024-01-01 01:00:00.0,b,1,2.0
                    """;
            try (PreparedStatement resume = connection.prepareStatement(resumeSql)) {
                for (int i = 0; i < 2; i++) {
                    try {
                        resume.execute();
                        Assert.fail("the prepared RESUME must refuse the switched bare name");
                    } catch (PSQLException e) {
                        Assert.assertNotNull(e.getServerErrorMessage());
                        TestUtils.assertEquals(refusal, e.getServerErrorMessage().getMessage());
                        // the position the server reports counts from 1
                        Assert.assertEquals(resumeSql.indexOf("mv") + 1, e.getServerErrorMessage().getPosition());
                    }
                    drainWalAndMatViewQueues();
                    Assert.assertEquals(viewSeqTxn, viewSeqTxn());
                    assertQueryResult(connection, "SELECT view_status, invalidation_reason FROM materialized_views()",
                            "view_status[VARCHAR],invalidation_reason[VARCHAR]\ninvalid,test invalidation\n");
                    assertQueryResult(connection, "SELECT * FROM mv ORDER BY ts", rows);
                }

                execute("ALTER MATERIALIZED VIEW mv AS (SELECT ts, sym, count() AS count, last(price) AS price FROM base SAMPLE BY 1h)");
                drainWalQueue();
                resume.execute();
            }
            drainWalAndMatViewQueues();
            assertQueryResult(connection, "SELECT view_status, invalidation_reason FROM materialized_views()",
                    "view_status[VARCHAR],invalidation_reason[VARCHAR]\nvalid,null\n");
            execute("INSERT INTO base (sym, price, ts) VALUES ('c', 3.0, '2024-01-01T02:10:00.000000Z')");
            drainWalAndMatViewQueues();
            assertQueryResult(connection, "SELECT * FROM mv ORDER BY ts", rows + "2024-01-01 02:00:00.0,c,1,3.0\n");
        });
    }

    @Test
    public void testResumeExecutedTwice() throws Exception {
        // RESUME on a valid view does nothing; RESUME SKIP BACKLOG on an invalid view makes it valid, and the second
        // execution finds it valid.
        assertWithPgServer(CONN_AWARE_ALL, (connection, _, _, _) -> {
            createBaseAndView();
            final TableToken viewToken = engine.verifyTableName("mv");
            final long viewSeqTxn = engine.getTableSequencerAPI().getTxnTracker(viewToken).getSeqTxn();
            try (PreparedStatement resume = connection.prepareStatement("REFRESH MATERIALIZED VIEW mv RESUME")) {
                resume.execute();
                resume.execute();
            }
            Assert.assertEquals(viewSeqTxn, engine.getTableSequencerAPI().getTxnTracker(viewToken).getSeqTxn());

            engine.getMatViewStateStore().enqueueInvalidate(viewToken, "test invalidation");
            drainWalAndMatViewQueues();
            assertQueryResult(connection, "SELECT view_status, invalidation_reason FROM materialized_views()",
                    "view_status[VARCHAR],invalidation_reason[VARCHAR]\ninvalid,test invalidation\n");
            try (PreparedStatement resume = connection.prepareStatement("REFRESH MATERIALIZED VIEW mv RESUME SKIP BACKLOG")) {
                resume.execute();
                drainWalAndMatViewQueues();
                resume.execute();
                drainWalAndMatViewQueues();
            }
            assertQueryResult(connection, "SELECT view_status, invalidation_reason FROM materialized_views()",
                    "view_status[VARCHAR],invalidation_reason[VARCHAR]\nvalid,null\n");
            execute("INSERT INTO base VALUES ('a', 5.0, '2024-01-05T00:10:00.000000Z')");
            drainWalAndMatViewQueues();
            assertQueryResult(connection, "SELECT * FROM mv ORDER BY ts", VIEW_ROWS + "2024-01-05 00:00:00.0,a,5.0\n");
        });
    }

    @Test
    public void testSetFormatExecutedTwice() throws Exception {
        // A second execution sets the format the view already has; the partitions the view gets afterward are born in
        // it, and SHOW CREATE prints it.
        assertWithPgServer(CONN_AWARE_ALL, (connection, _, _, _) -> {
            createBaseAndView();
            try (PreparedStatement setFormat = connection.prepareStatement("ALTER MATERIALIZED VIEW mv SET FORMAT PARQUET")) {
                for (int i = 0; i < 2; i++) {
                    setFormat.execute();
                    drainWalAndMatViewQueues();
                }
            }
            execute("INSERT INTO base VALUES ('a', 5.0, '2024-01-05T00:10:00.000000Z')");
            drainWalAndMatViewQueues();
            assertQueryResult(connection, "SELECT name, isParquet FROM table_partitions('mv') ORDER BY name", """
                    name[VARCHAR],isParquet[BIT]
                    2024-01-01,false
                    2024-01-02,false
                    2024-01-03,false
                    2024-01-04,false
                    2024-01-05,true
                    """);
            try (PreparedStatement show = connection.prepareStatement("SHOW CREATE MATERIALIZED VIEW mv")) {
                assertSingleDdl(show, "CREATE MATERIALIZED VIEW 'mv' WITH BASE 'base' REFRESH IMMEDIATE AS (\n"
                        + "SELECT ts, sym, sum(price) AS price FROM base SAMPLE BY 1h\n) PARTITION BY DAY FORMAT PARQUET;");
            }
            assertQueryResult(connection, "SELECT view_status, suspended FROM materialized_views() JOIN wal_tables() ON view_name = name",
                    "view_status[VARCHAR],suspended[BIT]\nvalid,false\n");
        });
    }

    @Test
    public void testShowCreateExecutedTwice() throws Exception {
        // a prepared SHOW CREATE prints the view's column list once a view ADD COLUMN makes its columns differ from
        // its SQL's, and SHOW CREATE DATABASE prints the same
        assertWithPgServer(CONN_AWARE_ALL, (connection, _, _, _) -> {
            createBaseAndView();
            final String sql = "SELECT ts, sym, sum(price) AS price FROM base SAMPLE BY 1h";
            final String noList = "CREATE MATERIALIZED VIEW 'mv' WITH BASE 'base' REFRESH IMMEDIATE AS (\n" + sql + "\n) PARTITION BY DAY;";
            final String withList = "CREATE MATERIALIZED VIEW 'mv' (\n\tts TIMESTAMP,\n\tsym SYMBOL NOCACHE,\n\tprice DOUBLE,\n\textra INT\n)"
                    + " WITH BASE 'base' REFRESH IMMEDIATE AS (\n" + sql + "\n) TIMESTAMP(ts) PARTITION BY DAY;";
            try (PreparedStatement show = connection.prepareStatement("SHOW CREATE MATERIALIZED VIEW mv")) {
                for (int i = 0; i < 2; i++) {
                    assertSingleDdl(show, noList);
                }
                execute("ALTER MATERIALIZED VIEW mv ADD COLUMN extra INT");
                drainWalAndMatViewQueues();
                for (int i = 0; i < 2; i++) {
                    assertSingleDdl(show, withList);
                }
            }
            try (Statement statement = connection.createStatement(); ResultSet rs = statement.executeQuery("SHOW CREATE DATABASE")) {
                boolean isViewFound = false;
                while (rs.next()) {
                    isViewFound |= withList.equals(rs.getString(1));
                }
                Assert.assertTrue(isViewFound);
            }
        });
    }

    // Arms the definition wait seam of the view to apply the WAL of every table, on a thread of its own, so that the
    // server's worker keeps no thread-local state of the apply, and to count its runs.
    private static void armSeamDrain(MatViewState state, AtomicInteger waitCount) {
        state.setOnDefinitionWaitForTesting(() -> {
            waitCount.incrementAndGet();
            final AtomicReference<Throwable> applierError = new AtomicReference<>();
            final Thread applier = new Thread(() -> {
                try {
                    drainWalQueue();
                } catch (Throwable th) {
                    applierError.set(th);
                } finally {
                    Path.clearThreadLocals();
                }
            }, "definition-applier");
            applier.start();
            try {
                applier.join();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new AssertionError(e);
            }
            if (applierError.get() != null) {
                throw new AssertionError(applierError.get());
            }
        });
    }

    // Describes the view's column change without executing it, then executes it, see
    // testColumnDdlDescribedWithoutExecutionKeepsMapping().
    private void assertColumnDdlDescribedWithoutExecution(
            Connection connection,
            String viewName,
            String columnDdl,
            String unmappedBefore,
            String ignoredBefore,
            String unmappedAfter,
            String ignoredAfter,
            String columnsBefore,
            String columnsAfter
    ) throws Exception {
        final String columnsSql = "SELECT \"column\", type FROM table_columns('" + viewName + "')";
        assertQueryResult(connection, columnsSql, columnsBefore);
        try (PreparedStatement statement = connection.prepareStatement("ALTER MATERIALIZED VIEW " + viewName + ' ' + columnDdl)) {
            statement.getMetaData();
            assertMapping(viewName, unmappedBefore, ignoredBefore);
            drainWalAndMatViewQueues();
            assertQueryResult(connection, columnsSql, columnsBefore);
            // an incremental refresh keeps its copier while the view's columns stay
            execute("INSERT INTO base VALUES ('a', 6.0, '2024-01-06T00:10:00.000000Z')");
            drainWalAndMatViewQueues();
            assertMapping(viewName, unmappedBefore, ignoredBefore);
            statement.execute();
            assertMapping(viewName, unmappedAfter, ignoredAfter);
        }
        drainWalAndMatViewQueues();
        assertQueryResult(connection, columnsSql, columnsAfter);
        execute("REFRESH MATERIALIZED VIEW " + viewName + " FULL");
        drainWalAndMatViewQueues();
        assertMapping(viewName, unmappedAfter, ignoredAfter);
    }

    private void assertColumnDdlExecutedTwice(Connection connection, String addError, String dropError) throws Exception {
        createBaseAndView();
        try (PreparedStatement add = connection.prepareStatement("ALTER MATERIALIZED VIEW mv ADD COLUMN extra INT")) {
            add.execute();
            assertMapping("mv", "extra", "");
            drainWalAndMatViewQueues();
            try {
                add.execute();
                Assert.fail("the second ADD COLUMN must fail");
            } catch (PSQLException e) {
                TestUtils.assertContains(e.getMessage(), addError);
            }
            assertMapping("mv", "extra", "");
            drainWalAndMatViewQueues();
        }
        assertQueryResult(connection, "SELECT \"column\", type FROM table_columns('mv')", """
                column[VARCHAR],type[VARCHAR]
                ts,TIMESTAMP
                sym,SYMBOL
                price,DOUBLE
                extra,INT
                """);
        try (PreparedStatement drop = connection.prepareStatement("ALTER MATERIALIZED VIEW mv DROP COLUMN extra")) {
            drop.execute();
            assertMapping("mv", "", "");
            drainWalAndMatViewQueues();
            try {
                drop.execute();
                Assert.fail("the second DROP COLUMN must fail");
            } catch (PSQLException e) {
                TestUtils.assertContains(e.getMessage(), dropError);
            }
            assertMapping("mv", "", "");
            drainWalAndMatViewQueues();
        }
        assertQueryResult(connection, "SELECT \"column\", type FROM table_columns('mv')", """
                column[VARCHAR],type[VARCHAR]
                ts,TIMESTAMP
                sym,SYMBOL
                price,DOUBLE
                """);
        // the view's WAL is not suspended, and the view still refreshes
        execute("INSERT INTO base VALUES ('a', 5.0, '2024-01-05T00:10:00.000000Z')");
        drainWalAndMatViewQueues();
        assertQueryResult(connection, "SELECT view_status, suspended FROM materialized_views() JOIN wal_tables() ON view_name = name",
                "view_status[VARCHAR],suspended[BIT]\nvalid,false\n");
        assertQueryResult(connection, "SELECT * FROM mv ORDER BY ts", VIEW_ROWS + "2024-01-05 00:00:00.0,a,5.0\n");
        assertMapping("mv", "", "");
    }

    // Asserts the column mapping materialized_views() reports for the view, through the engine.
    private void assertMapping(String viewName, String unmappedViewColumns, String ignoredQueryColumns) throws Exception {
        assertQuery("SELECT unmapped_view_columns, ignored_query_columns, unmapped_view_columns IS NULL unmapped_is_null, "
                + "ignored_query_columns IS NULL ignored_is_null FROM materialized_views() WHERE view_name = '" + viewName + "'")
                .noLeakCheck()
                .noRandomAccess()
                .returns("unmapped_view_columns\tignored_query_columns\tunmapped_is_null\tignored_is_null\n"
                        + unmappedViewColumns + '\t' + ignoredQueryColumns + "\tfalse\tfalse\n");
    }

    // The error a fresh compile of the statement returns over the connection.
    private static ServerErrorMessage freshError(Connection connection, String sql) throws Exception {
        try (Statement statement = connection.createStatement()) {
            statement.execute(sql);
            Assert.fail("a fresh compile must refuse: " + sql);
            return null;
        } catch (PSQLException e) {
            Assert.assertNotNull(e.getServerErrorMessage());
            return e.getServerErrorMessage();
        }
    }

    private static long viewSeqTxn() {
        return engine.getTableSequencerAPI().lastTxn(engine.verifyTableName("mv"));
    }

    private static void assertSingleDdl(PreparedStatement show, String expected) throws Exception {
        try (ResultSet rs = show.executeQuery()) {
            Assert.assertTrue(rs.next());
            Assert.assertEquals(expected, rs.getString(1));
            Assert.assertFalse(rs.next());
        }
    }

    private static void assertQueryResult(Connection connection, String sql, String expected) throws Exception {
        try (Statement statement = connection.createStatement(); ResultSet rs = statement.executeQuery(sql)) {
            sink.clear();
            assertResultSet(expected, sink, rs);
        }
    }

    // One base row a day for four days; the view keeps hourly sums.
    private static void createBaseAndView() throws SqlException {
        execute("CREATE TABLE base (sym SYMBOL, price DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
        execute("""
                INSERT INTO base VALUES
                ('a', 1.0, '2024-01-01T00:10:00.000000Z'),
                ('a', 2.0, '2024-01-02T00:10:00.000000Z'),
                ('a', 3.0, '2024-01-03T00:10:00.000000Z'),
                ('a', 4.0, '2024-01-04T00:10:00.000000Z')
                """);
        drainWalQueue();
        execute("CREATE MATERIALIZED VIEW mv AS (SELECT ts, sym, sum(price) AS price FROM base SAMPLE BY 1h) PARTITION BY DAY");
        drainWalAndMatViewQueues();
    }
}
