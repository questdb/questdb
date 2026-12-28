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

import io.questdb.Metrics;
import io.questdb.PropertyKey;
import io.questdb.griffin.QueryEngine;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.mp.WorkerPoolUtils;
import io.questdb.std.str.StringSink;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.std.TestFilesFacadeImpl;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.sql.CallableStatement;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Types;

import static io.questdb.cairo.sql.SqlExecutionCircuitBreaker.TIMEOUT_FAIL_ON_FIRST_CHECK;

public class PGFunctionsTest extends BasePGTest {
    private static final String ALL_NULL_CASE = "(CASE WHEN x > 0 THEN NULL END)";

    @Test
    public void testAllNullCaseCastPreparedTwice() throws Exception {
        // The all-NULL CASE frees its condition, bind variable included, when it folds at compile
        // time; the prepared statement still serves NULL rows for a new bind value.
        assertWithPgServer(CONN_AWARE_ALL, (connection, _, _, _) -> {
            createAllNullCaseTable(connection);
            final String nullRows = """
                    x[INTEGER],v[INTEGER]
                    1,null
                    -1,null
                    null,null
                    3,null
                    """;
            try (PreparedStatement ps = connection.prepareStatement("SELECT x, (CASE WHEN x > ? THEN NULL END)::int v FROM t")) {
                ps.setInt(1, 0);
                try (ResultSet rs = ps.executeQuery()) {
                    assertResultSet(nullRows, sink, rs);
                }
                ps.setInt(1, 5);
                try (ResultSet rs = ps.executeQuery()) {
                    assertResultSet(nullRows, sink, rs);
                }
            }
        });
    }

    @Test
    public void testAllNullCaseWithBoundOperandPreparedTwice() throws Exception {
        // The parent's other operand is a bind variable, bound to a value and then to NULL. The
        // reference spells the CASE as the NULL literal.
        assertWithPgServer(CONN_AWARE_ALL, (connection, _, _, _) -> {
            createAllNullCaseTable(connection);
            final String sql = "SELECT x, %1$s + ? a, ? - %1$s b, %1$s = ? c FROM t";
            final StringSink expected = new StringSink();
            try (
                    PreparedStatement reference = connection.prepareStatement(String.format(sql, "NULL"));
                    PreparedStatement actual = connection.prepareStatement(String.format(sql, ALL_NULL_CASE));
                    PreparedStatement added = connection.prepareStatement("SELECT x, " + ALL_NULL_CASE + " + ? a FROM t")
            ) {
                for (int i = 0; i < 2; i++) {
                    for (int parameter = 1; parameter <= 3; parameter++) {
                        if (i == 0) {
                            reference.setInt(parameter, 5);
                            actual.setInt(parameter, 5);
                        } else {
                            reference.setNull(parameter, Types.INTEGER);
                            actual.setNull(parameter, Types.INTEGER);
                        }
                    }
                    try (ResultSet rs = reference.executeQuery()) {
                        expected.clear();
                        printToSink(expected, rs, null);
                    }
                    try (ResultSet rs = actual.executeQuery()) {
                        assertResultSet(expected, sink, rs);
                    }
                    if (i == 0) {
                        added.setInt(1, 5);
                    } else {
                        added.setNull(1, Types.INTEGER);
                    }
                    try (ResultSet rs = added.executeQuery()) {
                        assertResultSet("""
                                x[INTEGER],a[INTEGER]
                                1,null
                                -1,null
                                null,null
                                3,null
                                """, sink, rs);
                    }
                }
            }
        });
    }

    @Test
    public void testListTablesDoesntLeakMetaFds() throws Exception {
        maxQueryTime = TIMEOUT_FAIL_ON_FIRST_CHECK;
        assertWithPgServer(CONN_AWARE_ALL, (connection, _, _, _) -> {
            try (CallableStatement st1 = connection.prepareCall("create table a (i int)")) {
                st1.execute();
            }
            sink.clear();
            long openFilesBefore = TestFilesFacadeImpl.INSTANCE.getOpenFileCount();
            // tables() honors the circuit breaker, so with a breaker that trips on the first check
            // the listing is aborted before it acquires any metadata. It must not leak metadata FDs.
            try (PreparedStatement ps = connection.prepareStatement("select id,table_name,designatedTimestamp,partitionBy,maxUncommittedRows,o3MaxLag from tables()")) {
                ps.executeQuery();
                Assert.fail("expected the query to be aborted by the circuit breaker");
            } catch (SQLException e) {
                TestUtils.assertContains(e.getMessage(), "timeout, query aborted");
            }
            engine.releaseAllReaders();
            long openFilesAfter = TestFilesFacadeImpl.INSTANCE.getOpenFileCount();
            Assert.assertEquals(openFilesBefore, openFilesAfter);
        });
    }

    @Test
    public void testModeOverOnlyNullGroupsPreparedTwice() throws Exception {
        // 100-row page frames spread each group over 40 frames. Group nulls is NULL throughout, group
        // some holds X on the days divisible by 4, and group vals holds A on two rows in three. The
        // shared worker count turns on the parallel GROUP BY plan.
        final int previousWorkerCount = sharedQueryWorkerCount;
        sharedQueryWorkerCount = 4;
        try {
            assertModeOverOnlyNullGroupsPreparedTwice();
        } finally {
            sharedQueryWorkerCount = previousWorkerCount;
        }
    }

    private static void createAllNullCaseTable(Connection connection) throws SQLException {
        try (Statement statement = connection.createStatement()) {
            statement.execute("CREATE TABLE t (ts TIMESTAMP, x INT) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL");
            statement.execute("""
                    INSERT INTO t VALUES
                      ('2026-04-01T00:00:00.000000Z', 1),
                      ('2026-04-01T00:30:00.000000Z', -1),
                      ('2026-04-01T01:00:00.000000Z', NULL),
                      ('2026-04-01T01:30:00.000000Z', 3)""");
        }
    }

    private void assertModeOverOnlyNullGroupsPreparedTwice() throws Exception {
        assertWithPgServer(CONN_AWARE_ALL, (connection, _, _, _) -> {
            try (Statement statement = connection.createStatement()) {
                statement.execute("""
                        CREATE TABLE tab AS (
                            SELECT
                                ts, k,
                                CASE g WHEN 1 THEN 'vx' WHEN 2 THEN 'va' WHEN 3 THEN 'vb' END::VARCHAR v,
                                CASE g WHEN 1 THEN 'sx' WHEN 2 THEN 'sa' WHEN 3 THEN 'sb' END s,
                                CASE g WHEN 1 THEN 'yx' WHEN 2 THEN 'ya' WHEN 3 THEN 'yb' END::SYMBOL sym,
                                CASE g WHEN 1 THEN 3L WHEN 2 THEN 1L WHEN 3 THEN 2L END l
                            FROM (
                                SELECT
                                    ((x - 1) * 864_000_000L)::TIMESTAMP ts,
                                    CASE x % 3 WHEN 0 THEN 'nulls' WHEN 1 THEN 'some' ELSE 'vals' END::SYMBOL k,
                                    CASE
                                        WHEN x % 3 = 1 AND ((x - 1) / 100) % 4 = 0 THEN 1
                                        WHEN x % 3 = 2 AND (x / 3) % 3 <> 0 THEN 2
                                        WHEN x % 3 = 2 THEN 3
                                        ELSE 0
                                    END g
                                FROM long_sequence(4_000)
                            )
                        ) TIMESTAMP(ts) PARTITION BY DAY""");
            }
            // The query pool runs the page frame tasks, so several workers aggregate each group.
            final TestWorkerPool queryPool = new TestWorkerPool("query", 4, Metrics.DISABLED, WorkerPoolMode.LEGACY);
            WorkerPoolUtils.setupQueryJobs(queryPool, engine, true);
            queryPool.start(LOG);
            try {
                final String sql = "SELECT k, mode(v) v, mode(s) s, mode(sym) sym, mode(l) l FROM tab WHERE k <> ? ORDER BY k";
                try (PreparedStatement explain = connection.prepareStatement("EXPLAIN " + sql)) {
                    explain.setString(1, "none");
                    try (ResultSet rs = explain.executeQuery()) {
                        sink.clear();
                        printToSink(sink, rs, null);
                        if (engine.getConfiguration().getSqlQueryEngine() == QueryEngine.BATCH) {
                            // The test query pool uses WorkerPoolMode.LEGACY, so batch executes single-threaded.
                            TestUtils.assertContains(sink, "Group By");
                            TestUtils.assertContains(sink, "mode(v) AS v, mode(s) AS s, mode(sym) AS sym, mode(l) AS l");
                        } else {
                            TestUtils.assertContains(sink, "Group By workers:");
                        }
                    }
                }
                try (PreparedStatement ps = connection.prepareStatement(sql)) {
                    for (int i = 0; i < 2; i++) {
                        ps.setString(1, "none");
                        try (ResultSet rs = ps.executeQuery()) {
                            assertResultSet("""
                                    k[VARCHAR],v[VARCHAR],s[VARCHAR],sym[VARCHAR],l[BIGINT]
                                    nulls,null,null,null,null
                                    some,vx,sx,yx,3
                                    vals,va,sa,ya,1
                                    """, sink, rs);
                        }
                    }
                }
            } finally {
                queryPool.halt();
            }
        }, () -> setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 100));
    }
}
