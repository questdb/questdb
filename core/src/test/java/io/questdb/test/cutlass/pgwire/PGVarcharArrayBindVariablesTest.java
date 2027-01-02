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

import io.questdb.ServerMain;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.security.AllowAllSecurityContext;
import io.questdb.cairo.sql.Record;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.batch.BatchRecord;
import io.questdb.griffin.engine.functions.bind.BindVariableServiceImpl;
import io.questdb.griffin.engine.functions.test.TestLatchedCounterFunctionFactory;
import io.questdb.std.Misc;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractBootstrapTest;
import io.questdb.test.TestServerMain;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

import java.sql.Array;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Types;
import java.util.Properties;
import java.util.concurrent.atomic.AtomicInteger;

import static io.questdb.test.cutlass.pgwire.BasePGTest.assertResultSet;
import static io.questdb.test.tools.TestUtils.unchecked;

public class PGVarcharArrayBindVariablesTest extends AbstractBootstrapTest {
    @Before
    public void setUp() {
        super.setUp();
        unchecked(() -> createDummyConfiguration());
        dbPath.parent().$();
    }

    @Test
    public void testStartupEngineSelectsPreparedPlan() throws Exception {
        assertMemoryLeak(() -> {
            createDummyConfiguration(
                    "pg.worker.count=1",
                    "pg.select.cache.enabled=true",
                    "pg.insert.cache.enabled=true",
                    "debug.enable.test.factories=true",
                    "cairo.sql.query.engine=batch"
            );
            try (ServerMain server = TestServerMain.createWithManualWalRun(getServerMainArgs())) {
                server.start();
                server.getEngine().execute("create table dst (i long)");
                AtomicInteger legacyGets = new AtomicInteger();
                AtomicInteger batchGets = new AtomicInteger();
                TestLatchedCounterFunctionFactory.reset(new TestLatchedCounterFunctionFactory.Callback() {
                    @Override
                    public boolean onGet(Record rec, int count) {
                        (rec instanceof BatchRecord ? batchGets : legacyGets).incrementAndGet();
                        return true;
                    }
                });
                for (String options : new String[]{
                        "-c statement_timeout=30000 -c query_engine=legacy",
                        "-cquery_engine=batch -c statement_timeout=30000",
                        "-cquery_engine=legacy",
                        null
                }) {
                    boolean batch = options == null || options.contains("engine=batch");
                    try (Connection connection = getConnection(server, options);
                         PreparedStatement insert = connection.prepareStatement("insert into dst select x from long_sequence(3) where test_latched_counter()");
                         PreparedStatement query = connection.prepareStatement("select ? as arr")) {
                        int previousLegacyGets = legacyGets.get();
                        int previousBatchGets = batchGets.get();
                        Assert.assertEquals(3, insert.executeUpdate());
                        Assert.assertEquals(previousLegacyGets + (batch ? 0 : 3), legacyGets.get());
                        Assert.assertEquals(previousBatchGets + (batch ? 3 : 0), batchGets.get());
                        // both engines compute a VARCHAR[] column
                        query.setArray(1, connection.createArrayOf("varchar", new String[]{"keep"}));
                        try (ResultSet rows = query.executeQuery()) {
                            Assert.assertTrue(rows.next());
                            Assert.assertEquals("{keep}", rows.getString(1));
                            Assert.assertFalse(rows.next());
                        }
                    }
                }
                for (String invalid : new String[]{"-c query_engine=typo", "-cquery_engine=", "-c query_engine"}) {
                    try (Connection ignored = getConnection(server, invalid)) {
                        Assert.fail();
                    } catch (SQLException e) {
                        TestUtils.assertContains(e.getMessage(), "invalid query_engine");
                    }
                }
            } finally {
                TestLatchedCounterFunctionFactory.reset(null);
            }
        });
    }

    @Test
    public void testBindSingleElemVariable() throws Exception {
        assertMemoryLeak(() -> {
            createDummyConfiguration(
                    "pg.select.cache.enabled=true"
            );

            try (final ServerMain serverMain = TestServerMain.createWithManualWalRun(getServerMainArgs())) {
                serverMain.start();
                createTable(serverMain, "sym_col", "symbol");
                try (Connection connection = getConnection(serverMain)) {
                    try (final PreparedStatement stmt = connection.prepareStatement("SELECT * FROM tab where sym_col in (?)")) {
                        stmt.setString(1, "a");
                        try (final ResultSet resultSet = stmt.executeQuery()) {
                            assertResultSet(
                                    """
                                            ts[TIMESTAMP],sym_col[VARCHAR]
                                            2023-01-01 09:10:00.0,a
                                            2023-01-01 09:15:00.0,a
                                            2023-01-01 09:17:00.0,a
                                            2023-01-01 09:19:00.0,a
                                            """,
                                    new StringSink(),
                                    resultSet
                            );
                        }
                    }
                }
            }
        });
    }

    @Test
    public void testBindStrListsVariable() throws Exception {
        assertMemoryLeak(() -> {
            createDummyConfiguration(
                    "pg.select.cache.enabled=true"
            );

            try (final ServerMain serverMain = TestServerMain.createWithManualWalRun(getServerMainArgs())) {
                serverMain.start();
                createTable(serverMain, "str_col", "string");
                try (Connection connection = getConnection(serverMain)) {
                    try (final PreparedStatement stmt = connection.prepareStatement("explain SELECT * FROM tab where str_col in (?)")) {
                        Array array = connection.createArrayOf("varchar", new String[]{"a"});
                        stmt.setArray(1, array);
                        try (final ResultSet resultSet = stmt.executeQuery()) {
                            assertResultSet(
                                    serverMain.getEngine().getConfiguration().getSqlQueryEngine() == QueryEngine.BATCH
                                            ? """
                                            QUERY PLAN[VARCHAR]
                                            -----------------------------------------------
                                            | Id | Seg | Operation      | Table | Workers |
                                            -----------------------------------------------
                                            |  0 | S0  | Ordered Gather |       |       1 |
                                            -----------------------------------------------
                                            |* 1 | S1  | └─Table Scan   | tab   |       2 |
                                            -----------------------------------------------
                                            
                                              1 - filter: str_col IN ($1)
                                            
                                            Note
                                              - operation 0 restores scan order for the result
                                              - output ordered by ts
                                            """
                                            : """
                                            QUERY PLAN[VARCHAR]
                                            Async Filter workers: 2
                                              filter: str_col in $0::varchar[]
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: tab
                                            """,
                                    Misc.getThreadLocalSink(),
                                    resultSet
                            );
                        }
                    }

                    try (final PreparedStatement stmt = connection.prepareStatement("SELECT * FROM tab where str_col in (?)")) {
                        Array array = connection.createArrayOf("varchar", new String[]{"a", "b"});
                        stmt.setArray(1, array);
                        try (final ResultSet resultSet = stmt.executeQuery()) {
                            assertResultSet(
                                    """
                                            ts[TIMESTAMP],str_col[VARCHAR]
                                            2023-01-01 09:10:00.0,a
                                            2023-01-01 09:13:00.0,b
                                            2023-01-01 09:14:00.0,b
                                            2023-01-01 09:15:00.0,a
                                            2023-01-01 09:17:00.0,a
                                            2023-01-01 09:18:00.0,b
                                            2023-01-01 09:19:00.0,a
                                            """,
                                    new StringSink(),
                                    resultSet
                            );
                        }

                        stmt.clearParameters();
                        Array array1 = connection.createArrayOf("text", new String[]{"a"});
                        stmt.setArray(1, array1);
                        try (final ResultSet resultSet = stmt.executeQuery()) {
                            assertResultSet(
                                    """
                                            ts[TIMESTAMP],str_col[VARCHAR]
                                            2023-01-01 09:10:00.0,a
                                            2023-01-01 09:15:00.0,a
                                            2023-01-01 09:17:00.0,a
                                            2023-01-01 09:19:00.0,a
                                            """,
                                    new StringSink(),
                                    resultSet
                            );
                        }

                        stmt.clearParameters();
                        Array array2 = connection.createArrayOf("text", new String[]{});
                        stmt.setArray(1, array2);
                        try (final ResultSet resultSet = stmt.executeQuery()) {
                            assertResultSet(
                                    """
                                            ts[TIMESTAMP],str_col[VARCHAR]
                                            """,
                                    new StringSink(),
                                    resultSet
                            );
                        }

                        stmt.clearParameters();
                        Array array3 = connection.createArrayOf("VARCHAR", new String[]{"b", null});
                        stmt.setArray(1, array3);
                        try (final ResultSet resultSet = stmt.executeQuery()) {
                            assertResultSet(
                                    """
                                            ts[TIMESTAMP],str_col[VARCHAR]
                                            2023-01-01 09:11:00.0,null
                                            2023-01-01 09:12:00.0,null
                                            2023-01-01 09:13:00.0,b
                                            2023-01-01 09:14:00.0,b
                                            2023-01-01 09:16:00.0,null
                                            2023-01-01 09:18:00.0,b
                                            """,
                                    new StringSink(),
                                    resultSet
                            );
                        }
                    }
                }
            }
        });
    }

    @Test
    public void testBindSymbolListsVariable() throws Exception {
        assertMemoryLeak(() -> {
            createDummyConfiguration(
                    "pg.select.cache.enabled=true"
            );

            try (final ServerMain serverMain = TestServerMain.createWithManualWalRun(getServerMainArgs())) {
                serverMain.start();
                createTable(serverMain, "sym_col", "symbol");
                try (Connection connection = getConnection(serverMain)) {
                    try (final PreparedStatement stmt = connection.prepareStatement("explain SELECT * FROM tab where sym_col in (?)")) {
                        Array array = connection.createArrayOf("varchar", new String[]{"a"});
                        stmt.setArray(1, array);
                        try (final ResultSet resultSet = stmt.executeQuery()) {
                            assertResultSet(
                                    serverMain.getEngine().getConfiguration().getSqlQueryEngine() == QueryEngine.BATCH
                                            ? """
                                            QUERY PLAN[VARCHAR]
                                            -----------------------------------------------
                                            | Id | Seg | Operation      | Table | Workers |
                                            -----------------------------------------------
                                            |  0 | S0  | Ordered Gather |       |       1 |
                                            -----------------------------------------------
                                            |* 1 | S1  | └─Table Scan   | tab   |       2 |
                                            -----------------------------------------------
                                            
                                              1 - filter: sym_col IN ($1)
                                            
                                            Note
                                              - operation 0 restores scan order for the result
                                              - output ordered by ts
                                            """
                                            : """
                                            QUERY PLAN[VARCHAR]
                                            Async Filter workers: 2
                                              filter: sym_col in $0::varchar[]
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: tab
                                            """,
                                    Misc.getThreadLocalSink(),
                                    resultSet
                            );
                        }
                    }

                    try (final PreparedStatement stmt = connection.prepareStatement("SELECT * FROM tab where sym_col in (?)")) {
                        Array array = connection.createArrayOf("varchar", new String[]{"a", "b"});
                        stmt.setArray(1, array);
                        try (final ResultSet resultSet = stmt.executeQuery()) {
                            assertResultSet(
                                    """
                                            ts[TIMESTAMP],sym_col[VARCHAR]
                                            2023-01-01 09:10:00.0,a
                                            2023-01-01 09:13:00.0,b
                                            2023-01-01 09:14:00.0,b
                                            2023-01-01 09:15:00.0,a
                                            2023-01-01 09:17:00.0,a
                                            2023-01-01 09:18:00.0,b
                                            2023-01-01 09:19:00.0,a
                                            """,
                                    new StringSink(),
                                    resultSet
                            );
                        }

                        stmt.clearParameters();
                        Array array1 = connection.createArrayOf("text", new String[]{"a"});
                        stmt.setArray(1, array1);
                        try (final ResultSet resultSet = stmt.executeQuery()) {
                            assertResultSet(
                                    """
                                            ts[TIMESTAMP],sym_col[VARCHAR]
                                            2023-01-01 09:10:00.0,a
                                            2023-01-01 09:15:00.0,a
                                            2023-01-01 09:17:00.0,a
                                            2023-01-01 09:19:00.0,a
                                            """,
                                    new StringSink(),
                                    resultSet
                            );
                        }

                        stmt.clearParameters();
                        Array array2 = connection.createArrayOf("text", new String[]{});
                        stmt.setArray(1, array2);
                        try (final ResultSet resultSet = stmt.executeQuery()) {
                            assertResultSet(
                                    """
                                            ts[TIMESTAMP],sym_col[VARCHAR]
                                            """,
                                    new StringSink(),
                                    resultSet
                            );
                        }

                        stmt.clearParameters();
                        Array array3 = connection.createArrayOf("VARCHAR", new String[]{"b", null});
                        stmt.setArray(1, array3);
                        try (final ResultSet resultSet = stmt.executeQuery()) {
                            assertResultSet(
                                    """
                                            ts[TIMESTAMP],sym_col[VARCHAR]
                                            2023-01-01 09:11:00.0,null
                                            2023-01-01 09:12:00.0,null
                                            2023-01-01 09:13:00.0,b
                                            2023-01-01 09:14:00.0,b
                                            2023-01-01 09:16:00.0,null
                                            2023-01-01 09:18:00.0,b
                                            """,
                                    new StringSink(),
                                    resultSet
                            );
                        }

                        stmt.clearParameters();
                        Array array4 = connection.createArrayOf("VARCHAR", new String[]{"a", "c"});
                        stmt.setArray(1, array4);
                        try (final ResultSet resultSet = stmt.executeQuery()) {
                            assertResultSet(
                                    """
                                            ts[TIMESTAMP],sym_col[VARCHAR]
                                            2023-01-01 09:10:00.0,a
                                            2023-01-01 09:15:00.0,a
                                            2023-01-01 09:17:00.0,a
                                            2023-01-01 09:19:00.0,a
                                            """,
                                    new StringSink(),
                                    resultSet
                            );
                        }

                        stmt.clearParameters();
                        stmt.setArray(1, null);
                        try (final ResultSet resultSet = stmt.executeQuery()) {
                            assertResultSet(
                                    """
                                            ts[TIMESTAMP],sym_col[VARCHAR]
                                            """,
                                    new StringSink(),
                                    resultSet
                            );
                        }
                    }
                }
            }
        });
    }

    @Test
    public void testBindVarcharArrayWithSpecialCharacters() throws Exception {
        assertMemoryLeak(() -> {
            createDummyConfiguration(
                    "pg.select.cache.enabled=true"
            );

            try (final ServerMain serverMain = TestServerMain.createWithManualWalRun(getServerMainArgs())) {
                serverMain.start();
                final CairoEngine engine = serverMain.getEngine();
                try (
                        SqlExecutionContext executionContext = new SqlExecutionContextImpl(engine, 1)
                                .with(AllowAllSecurityContext.INSTANCE, new BindVariableServiceImpl(engine.getConfiguration()))
                ) {
                    engine.execute(
                            "create table special_chars (ts TIMESTAMP, val varchar) timestamp(ts) partition by day",
                            executionContext
                    );
                    engine.execute(
                            "insert into special_chars(ts, val) values " +
                                    "(cast('2023-01-01T09:10:00.000000Z' as TIMESTAMP), 'hello\\world')," +  // backslash
                                    "(cast('2023-01-01T09:11:00.000000Z' as TIMESTAMP), 'say\"hi')," +       // quote
                                    "(cast('2023-01-01T09:12:00.000000Z' as TIMESTAMP), 'a,b,c')," +         // commas
                                    "(cast('2023-01-01T09:13:00.000000Z' as TIMESTAMP), '{braces}')," +      // braces
                                    "(cast('2023-01-01T09:14:00.000000Z' as TIMESTAMP), 'normal')",
                            executionContext
                    );
                }
                drainWalQueue(engine);

                try (Connection connection = getConnection(serverMain)) {
                    // Test with backslash in array
                    try (final PreparedStatement stmt = connection.prepareStatement("SELECT * FROM special_chars WHERE val IN (?)")) {
                        Array array = connection.createArrayOf("varchar", new String[]{"hello\\world", "normal"});
                        stmt.setArray(1, array);
                        try (final ResultSet resultSet = stmt.executeQuery()) {
                            assertResultSet(
                                    """
                                            ts[TIMESTAMP],val[VARCHAR]
                                            2023-01-01 09:10:00.0,hello\\world
                                            2023-01-01 09:14:00.0,normal
                                            """,
                                    new StringSink(),
                                    resultSet
                            );
                        }
                    }

                    // Test with quote in array
                    try (final PreparedStatement stmt = connection.prepareStatement("SELECT * FROM special_chars WHERE val IN (?)")) {
                        Array array = connection.createArrayOf("varchar", new String[]{"say\"hi"});
                        stmt.setArray(1, array);
                        try (final ResultSet resultSet = stmt.executeQuery()) {
                            assertResultSet(
                                    """
                                            ts[TIMESTAMP],val[VARCHAR]
                                            2023-01-01 09:11:00.0,say"hi
                                            """,
                                    new StringSink(),
                                    resultSet
                            );
                        }
                    }

                    // Test with commas and braces
                    try (final PreparedStatement stmt = connection.prepareStatement("SELECT * FROM special_chars WHERE val IN (?)")) {
                        Array array = connection.createArrayOf("varchar", new String[]{"a,b,c", "{braces}"});
                        stmt.setArray(1, array);
                        try (final ResultSet resultSet = stmt.executeQuery()) {
                            assertResultSet(
                                    """
                                            ts[TIMESTAMP],val[VARCHAR]
                                            2023-01-01 09:12:00.0,a,b,c
                                            2023-01-01 09:13:00.0,{braces}
                                            """,
                                    new StringSink(),
                                    resultSet
                            );
                        }
                    }
                }
            }
        });
    }

    @Test
    public void testBindVarcharListOutput() throws Exception {
        try (final ServerMain serverMain = TestServerMain.createWithManualWalRun(getServerMainArgs())) {
            serverMain.start();
            try (Connection connection = getConnection(serverMain)) {
                try (PreparedStatement stmt = connection.prepareStatement("select ? as arr")) {
                    Array arr = connection.createArrayOf("varchar", new String[]{"❤️hello"});
                    stmt.setArray(1, arr);
                    try (ResultSet rs = stmt.executeQuery()) {
                        assertResultSet("""
                                        arr[ARRAY]
                                        {❤️hello}
                                        """,
                                Misc.getThreadLocalSink(),
                                rs
                        );
                    }
                }
            }
        }
    }

    @Test
    public void testBindArrayResultsOnBatchEngineMatchLegacy() throws Exception {
        // the batch engine computes an array bind of each element type a PG client can declare, as legacy does
        assertMemoryLeak(() -> {
            createDummyConfiguration("pg.select.cache.enabled=true");
            try (final ServerMain serverMain = TestServerMain.createWithManualWalRun(getServerMainArgs())) {
                serverMain.start();
                createTable(serverMain, "varchar_col", "varchar");
                serverMain.getEngine().execute("create table dst (v varchar, d double[], ts timestamp) timestamp(ts) partition by day");
                try (Connection legacy = getConnection(serverMain, "-cquery_engine=legacy");
                     Connection batch = getConnection(serverMain, "-cquery_engine=batch")) {
                    final String[] sqls = {
                            "select ? as arr",
                            "select ts, ? as arr from tab where ts < '2023-01-01T09:13'",
                            "select ? as arr, count() c from tab",
                            "select first(?) f from tab",
                            "select ts, ? as arr from tab order by ts desc limit 3",
                            "select ts, ? as arr, row_number() over (order by ts desc) rn from tab where ts < '2023-01-01T09:13'",
                            "select ? as arr from tab where ts < '2023-01-01T09:12' union all select ? from tab where ts < '2023-01-01T09:11'",
                            "select * from (select ts, ? as arr from tab) where ts > '2023-01-01T09:17'",
                            "with x as (select ts, ? as arr from tab) select * from x limit -2",
                            "select x.ts, x.arr, y.varchar_col from (select ts, ? as arr from tab) x join tab y on x.ts = y.ts where y.varchar_col = 'b'",
                            "select y.ts, x.arr from tab y join (select ts, ? as arr from tab where ts > '2023-01-01T09:16') x on x.ts = y.ts",
                            "insert into dst(v, ts) select ?, ts from tab",
                            "insert into dst(d, ts) select ?, ts from tab"
                    };
                    final Object[][] arrays = {
                            {"varchar", new String[]{"x", null, "", "a,b", "❤️", "多字节", "𝄞z"}},
                            {"text", new String[]{"β"}},
                            {"varchar", new String[]{}},
                            {"_varchar", null},
                            {"int4", new Integer[]{1, null}},
                            {"int4", new Integer[]{1, 2}},
                            {"_int4", null},
                            {"int2", new Short[]{7}},
                            {"bool", new Boolean[]{true}},
                            {"float4", new Float[]{1.5f}},
                            {"date", new java.sql.Date[]{java.sql.Date.valueOf("2024-02-29")}},
                            {"timestamp", new java.sql.Timestamp[]{java.sql.Timestamp.valueOf("1969-12-31 23:59:59.999999")}},
                            {"uuid", new java.util.UUID[]{new java.util.UUID(1, 2)}},
                            {"_uuid", null},
                            {"_bool", null},
                            {"_int2", null},
                            {"_float4", null},
                            {"_date", null},
                            {"_timestamp", null},
                            {"_bytea", null}
                    };
                    final StringSink expected = new StringSink();
                    final StringSink actual = new StringSink();
                    for (String sql : sqls) {
                        for (Object[] array : arrays) {
                            printArrayBindResult(legacy, sql, (String) array[0], (Object[]) array[1], expected);
                            printArrayBindResult(batch, sql, (String) array[0], (Object[]) array[1], actual);
                            TestUtils.assertEquals(sql + " with " + array[0], expected, actual);
                        }
                    }
                    try (PreparedStatement stmt = batch.prepareStatement("select ts, ? as arr from tab order by ts desc limit 2")) {
                        stmt.setArray(1, batch.createArrayOf("varchar", (Object[]) arrays[0][1]));
                        try (ResultSet rs = stmt.executeQuery()) {
                            Assert.assertEquals("_varchar", rs.getMetaData().getColumnTypeName(2));
                            for (int i = 0; i < 2; i++) {
                                Assert.assertTrue(rs.next());
                                // the text format lists the elements unquoted, as ArrayTypeDriver.arrayToPgWire renders them
                                Assert.assertEquals("{x,NULL,,a,b,❤️,多字节,𝄞z}", rs.getString(2));
                            }
                            Assert.assertFalse(rs.next());
                        }
                        stmt.setNull(1, Types.ARRAY, "_varchar");
                        try (ResultSet rs = stmt.executeQuery()) {
                            Assert.assertTrue(rs.next());
                            Assert.assertNull(rs.getString(2));
                        }
                    }
                    try (PreparedStatement stmt = batch.prepareStatement("select varchar_col, count() c from tab where varchar_col in (?) order by 1")) {
                        stmt.setArray(1, batch.createArrayOf("varchar", new String[]{"b", "❤️"}));
                        try (ResultSet rs = stmt.executeQuery()) {
                            assertResultSet("""
                                            varchar_col[VARCHAR],c[BIGINT]
                                            b,3
                                            """,
                                    Misc.getThreadLocalSink(),
                                    rs
                            );
                        }
                    }
                }
                try (Connection legacy = getConnection(serverMain, "-cquery_engine=legacy");
                     PreparedStatement stmt = legacy.prepareStatement("select count() count from dst");
                     ResultSet rs = stmt.executeQuery()) {
                    assertResultSet("count[BIGINT]\n0\n", Misc.getThreadLocalSink(), rs);
                }
            }
        });
    }

    @Test
    public void testBindVarcharListsVariable() throws Exception {
        assertMemoryLeak(() -> {
            createDummyConfiguration(
                    "pg.select.cache.enabled=true"
            );

            try (final ServerMain serverMain = TestServerMain.createWithManualWalRun(getServerMainArgs())) {
                serverMain.start();
                createTable(serverMain, "varchar_col", "varchar");
                try (Connection connection = getConnection(serverMain)) {
                    try (final PreparedStatement stmt = connection.prepareStatement("explain SELECT * FROM tab where varchar_col in (?)")) {
                        Array array = connection.createArrayOf("varchar", new String[]{"a"});
                        stmt.setArray(1, array);
                        try (final ResultSet resultSet = stmt.executeQuery()) {
                            assertResultSet(
                                    serverMain.getEngine().getConfiguration().getSqlQueryEngine() == QueryEngine.BATCH
                                            ? """
                                            QUERY PLAN[VARCHAR]
                                            -----------------------------------------------
                                            | Id | Seg | Operation      | Table | Workers |
                                            -----------------------------------------------
                                            |  0 | S0  | Ordered Gather |       |       1 |
                                            -----------------------------------------------
                                            |* 1 | S1  | └─Table Scan   | tab   |       2 |
                                            -----------------------------------------------
                                            
                                              1 - filter: varchar_col IN ($1)
                                            
                                            Note
                                              - operation 0 restores scan order for the result
                                              - output ordered by ts
                                            """
                                            : """
                                            QUERY PLAN[VARCHAR]
                                            Async Filter workers: 2
                                              filter: varchar_col in $0::varchar[]
                                                PageFrame
                                                    Row forward scan
                                                    Frame forward scan on: tab
                                            """,
                                    Misc.getThreadLocalSink(),
                                    resultSet
                            );
                        }
                    }

                    try (final PreparedStatement stmt = connection.prepareStatement("SELECT * FROM tab where varchar_col in (?)")) {
                        Array array = connection.createArrayOf("varchar", new String[]{"a", "b"});
                        stmt.setArray(1, array);
                        try (final ResultSet resultSet = stmt.executeQuery()) {
                            assertResultSet(
                                    """
                                            ts[TIMESTAMP],varchar_col[VARCHAR]
                                            2023-01-01 09:10:00.0,a
                                            2023-01-01 09:13:00.0,b
                                            2023-01-01 09:14:00.0,b
                                            2023-01-01 09:15:00.0,a
                                            2023-01-01 09:17:00.0,a
                                            2023-01-01 09:18:00.0,b
                                            2023-01-01 09:19:00.0,a
                                            """,
                                    new StringSink(),
                                    resultSet
                            );
                        }

                        stmt.clearParameters();
                        Array array1 = connection.createArrayOf("text", new String[]{"a"});
                        stmt.setArray(1, array1);
                        try (final ResultSet resultSet = stmt.executeQuery()) {
                            assertResultSet(
                                    """
                                            ts[TIMESTAMP],varchar_col[VARCHAR]
                                            2023-01-01 09:10:00.0,a
                                            2023-01-01 09:15:00.0,a
                                            2023-01-01 09:17:00.0,a
                                            2023-01-01 09:19:00.0,a
                                            """,
                                    new StringSink(),
                                    resultSet
                            );
                        }

                        stmt.clearParameters();
                        Array array2 = connection.createArrayOf("text", new String[]{});
                        stmt.setArray(1, array2);
                        try (final ResultSet resultSet = stmt.executeQuery()) {
                            assertResultSet(
                                    """
                                            ts[TIMESTAMP],varchar_col[VARCHAR]
                                            """,
                                    new StringSink(),
                                    resultSet
                            );
                        }

                        stmt.clearParameters();
                        Array array3 = connection.createArrayOf("VARCHAR", new String[]{"b", null});
                        stmt.setArray(1, array3);
                        try (final ResultSet resultSet = stmt.executeQuery()) {
                            assertResultSet(
                                    """
                                            ts[TIMESTAMP],varchar_col[VARCHAR]
                                            2023-01-01 09:11:00.0,null
                                            2023-01-01 09:12:00.0,null
                                            2023-01-01 09:13:00.0,b
                                            2023-01-01 09:14:00.0,b
                                            2023-01-01 09:16:00.0,null
                                            2023-01-01 09:18:00.0,b
                                            """,
                                    new StringSink(),
                                    resultSet
                            );
                        }
                    }
                }
            }
        });
    }

    private static void createTable(ServerMain serverMain, String colName, String colType) {
        final CairoEngine engine = serverMain.getEngine();
        try (
                SqlExecutionContext executionContext = new SqlExecutionContextImpl(engine, 1)
                        .with(AllowAllSecurityContext.INSTANCE, new BindVariableServiceImpl(engine.getConfiguration()))
        ) {
            engine.execute(
                    "create table tab (ts TIMESTAMP, " + colName + " " + colType + ") timestamp(ts) partition by day",
                    executionContext
            );
            engine.execute(
                    "insert into tab(ts, " + colName + ") values " +
                            "(cast('2023-01-01T09:10:00.000000Z' as TIMESTAMP), 'a')," +
                            "(cast('2023-01-01T09:11:00.000000Z' as TIMESTAMP), null)," +
                            "(cast('2023-01-01T09:12:00.000000Z' as TIMESTAMP), null)," +
                            "(cast('2023-01-01T09:13:00.000000Z' as TIMESTAMP), 'b')," +
                            "(cast('2023-01-01T09:14:00.000000Z' as TIMESTAMP), 'b')," +
                            "(cast('2023-01-01T09:15:00.000000Z' as TIMESTAMP), 'a')," +
                            "(cast('2023-01-01T09:16:00.000000Z' as TIMESTAMP), null)," +
                            "(cast('2023-01-01T09:17:00.000000Z' as TIMESTAMP), 'a')," +
                            "(cast('2023-01-01T09:18:00.000000Z' as TIMESTAMP), 'b')," +
                            "(cast('2023-01-01T09:19:00.000000Z' as TIMESTAMP), 'a')",
                    executionContext
            );
        } catch (SqlException e) {
            throw CairoException.critical(0).put("Could not create table: '").put(e.getFlyweightMessage());
        }
        drainWalQueue(engine);
    }

    /**
     * Prints the result of {@code sql}, each of whose parameters binds {@code elements} as an array of {@code type}, or
     * as a NULL of the array type {@code type} when {@code elements} is null, or prints the error.
     */
    private static void printArrayBindResult(Connection connection, String sql, String type, Object[] elements, StringSink sink) {
        sink.clear();
        try (PreparedStatement stmt = connection.prepareStatement(sql)) {
            for (int i = 1, n = stmt.getParameterMetaData().getParameterCount(); i <= n; i++) {
                if (elements == null) {
                    stmt.setNull(i, Types.ARRAY, type);
                } else {
                    stmt.setArray(i, connection.createArrayOf(type, elements));
                }
            }
            if (sql.startsWith("insert")) {
                sink.put(stmt.executeUpdate());
                return;
            }
            try (ResultSet rs = stmt.executeQuery()) {
                BasePGTest.printToSink(sink, rs, null);
            }
        } catch (SQLException e) {
            sink.put("error: ").put(e.getMessage());
        }
    }

    private static Connection getConnection(ServerMain serverMain) throws SQLException {
        return getConnection(serverMain, null);
    }

    private static Connection getConnection(ServerMain serverMain, String options) throws SQLException {
        final int port = serverMain.getConfiguration().getPGWireConfiguration().getBindPort();
        final Properties properties = new Properties();
        if (options != null) {
            properties.setProperty("options", options);
        }
        properties.setProperty("user", "admin");
        properties.setProperty("password", "quest");
        final String url = String.format("jdbc:postgresql://127.0.0.1:%d/qdb", port);
        return DriverManager.getConnection(url, properties);
    }
}
