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

import io.questdb.PropertyKey;
import io.questdb.cairo.TableReader;
import io.questdb.cutlass.pgwire.PGServer;
import io.questdb.griffin.engine.table.ParquetRowGroupFilter;
import io.questdb.griffin.engine.table.parquet.PartitionDescriptor;
import io.questdb.griffin.engine.table.parquet.PartitionEncoder;
import io.questdb.mp.WorkerPool;
import io.questdb.std.str.Path;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;

public class PGParquetTest extends BasePGTest {

    @Override
    @Before
    public void setUp() {
        super.setUp();
        node1.setProperty(PropertyKey.CAIRO_SQL_PAGE_FRAME_MAX_ROWS, 13);
        node1.setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 100);
    }

    @Test
    public void testNativePlanCacheRecompilesAfterParquetConversion() throws Exception {
        assertWithPgServer(CONN_AWARE_ALL, (connection, binary, mode, port) -> {
            try (PreparedStatement ps = connection.prepareStatement(
                    "CREATE TABLE x (val VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY"
            )) {
                Assert.assertFalse(ps.execute());
            }
            try (PreparedStatement ps = connection.prepareStatement(
                    """
                            INSERT INTO x
                            SELECT x::VARCHAR, timestamp_sequence('2024-01-01', 100_000)
                            FROM long_sequence(5000)
                            """
            )) {
                Assert.assertFalse(ps.execute());
            }

            try (PreparedStatement ps = connection.prepareStatement(
                    "INSERT INTO x VALUES ('5001', '2024-01-02T02:00:00.000000Z')"
            )) {
                Assert.assertFalse(ps.execute());
            }

            final String query = "SELECT val FROM x WHERE val = '-1'";
            final String expected = "val[VARCHAR]\n";
            try (PreparedStatement ps = connection.prepareStatement(query); ResultSet rs = ps.executeQuery()) {
                assertResultSet(expected, sink, rs);
            }

            try (PreparedStatement ps = connection.prepareStatement(
                    "ALTER TABLE x CONVERT PARTITION TO PARQUET WHERE ts >= 0 WITH (bloom_filter_columns = 'val')"
            )) {
                Assert.assertFalse(ps.execute());
            }

            ParquetRowGroupFilter.resetRowGroupsSkipped();
            try (PreparedStatement ps = connection.prepareStatement(query); ResultSet rs = ps.executeQuery()) {
                sink.clear();
                assertResultSet(expected, sink, rs);
            }
            Assert.assertTrue(ParquetRowGroupFilter.getRowGroupsSkipped() > 0);
        });
    }

    @Test
    public void testPageFrameMemoryPoolReuseWithParquetAndQueryCache() throws Exception {
        assertWithPgServer(CONN_AWARE_ALL, (connection, binary, mode, port) -> {
            try (PreparedStatement ps = connection.prepareStatement(
                    """
                            CREATE TABLE trades AS (
                              SELECT
                                timestamp_sequence('2026-01-01', 3600000000L) as timestamp,
                                case when (x - 1) / 2 % 4 = 0 then 'BTC'
                                     when (x - 1) / 2 % 4 = 1 then 'ETH'
                                     when (x - 1) / 2 % 4 = 2 then 'SOL'
                                     else 'DOGE' end as symbol,
                                x * 1.5 as price,
                                case when x % 2 = 1 then 'sell' else 'buy' end as side
                              FROM long_sequence(1000)
                            ) TIMESTAMP(timestamp) PARTITION BY DAY"""
            )) {
                Assert.assertFalse(ps.execute());
            }

            try (PreparedStatement ps = connection.prepareStatement(
                    "ALTER TABLE trades CONVERT PARTITION TO PARQUET WHERE timestamp >= 0"
            )) {
                Assert.assertFalse(ps.execute());
            }

            final String query = """
                    WITH
                    buy AS (SELECT timestamp, symbol, price FROM trades WHERE side = 'buy'),
                    sell AS (SELECT timestamp, symbol, price FROM trades WHERE side = 'sell')
                    SELECT
                       buy.timestamp as timestamp,
                       buy.symbol as symbol,
                       (buy.price - sell.price) as spread
                    FROM buy ASOF JOIN sell ON (symbol)
                    ORDER BY buy.timestamp
                    LIMIT 5""";

            final String expected = """
                    timestamp[TIMESTAMP],symbol[VARCHAR],spread[DOUBLE]
                    2026-01-01 01:00:00.0,BTC,1.5
                    2026-01-01 03:00:00.0,ETH,1.5
                    2026-01-01 05:00:00.0,SOL,1.5
                    2026-01-01 07:00:00.0,DOGE,1.5
                    2026-01-01 09:00:00.0,BTC,1.5
                    """;

            try (PreparedStatement ps = connection.prepareStatement(query)) {
                try (ResultSet rs = ps.executeQuery()) {
                    assertResultSet(expected, sink, rs);
                }
            }

            // hit query cache
            try (PreparedStatement ps = connection.prepareStatement(query)) {
                try (ResultSet rs = ps.executeQuery()) {
                    sink.clear();
                    assertResultSet(expected, sink, rs);
                }
            }
        });
    }

    @Test
    public void testParquetGroupByQueryCacheReuse() throws Exception {
        sharedQueryWorkerCount = 2; // Set to 2 to enable parallel query plans
        assertWithPgServer(CONN_AWARE_ALL, (connection, binary, mode, port) -> {
            try (PreparedStatement ps = connection.prepareStatement(
                    """
                            CREATE TABLE x AS (
                              SELECT
                                x as id,
                                x % 5 as key,
                                x * 1.5 as value,
                                timestamp_sequence('1970-01-01', 86400000000L) as ts
                              FROM long_sequence(1000)
                            ) TIMESTAMP(ts) PARTITION BY MONTH"""
            )) {
                Assert.assertFalse(ps.execute());
            }

            try (PreparedStatement ps = connection.prepareStatement(
                    "ALTER TABLE x CONVERT PARTITION TO PARQUET WHERE ts >= 0"
            )) {
                Assert.assertFalse(ps.execute());
            }

            final String query = "SELECT key, sum(value), count() FROM x GROUP BY key ORDER BY key";
            final String expected = """
                    key[BIGINT],sum[DOUBLE],count[BIGINT]
                    0,150750.0,200
                    1,149550.0,200
                    2,149850.0,200
                    3,150150.0,200
                    4,150450.0,200
                    """;

            try (PreparedStatement ps = connection.prepareStatement(query)) {
                try (ResultSet rs = ps.executeQuery()) {
                    assertResultSet(expected, sink, rs);
                }
            }

            try (PreparedStatement ps = connection.prepareStatement(query)) {
                try (ResultSet rs = ps.executeQuery()) {
                    sink.clear();
                    assertResultSet(expected, sink, rs);
                }
            }
        });
    }

    @Test
    public void testReadParquetPartialFieldIdsPreparedTwice() throws Exception {
        // DuckDB wrote BIGINT b, without a field id, at position 0 and INT a, of field id 0, at position 1, and
        // reads a = 0, 1, ..., 9 and b = 0, 10, ..., 90. The query workers turn on the parallel read_parquet().
        final int previousWorkerCount = sharedQueryWorkerCount;
        final String previousInputRoot = inputRoot;
        sharedQueryWorkerCount = 2;
        inputRoot = root;
        try {
            assertWithPgServer(CONN_AWARE_ALL, (connection, binary, mode, port) -> {
                java.nio.file.Files.copy(
                        java.nio.file.Paths.get(TestUtils.getTestResourcePath("/sqllogictest/data/parquet-testing/partial_field_ids_widths.parquet")),
                        java.nio.file.Paths.get(root, "partial_field_ids_widths.parquet"),
                        java.nio.file.StandardCopyOption.REPLACE_EXISTING
                );
                final String expected = """
                        a[INTEGER],b[BIGINT]
                        0,0
                        1,10
                        2,20
                        3,30
                        4,40
                        5,50
                        6,60
                        7,70
                        8,80
                        9,90
                        """;
                try (PreparedStatement ps = connection.prepareStatement("SELECT a, b FROM read_parquet('partial_field_ids_widths.parquet')")) {
                    for (int i = 0; i < 2; i++) {
                        try (ResultSet rs = ps.executeQuery()) {
                            sink.clear();
                            assertResultSet(expected, sink, rs);
                        }
                    }
                }
            });
        } finally {
            sharedQueryWorkerCount = previousWorkerCount;
            inputRoot = previousInputRoot;
        }
    }

    @Test
    public void testReadParquetSchemaChangeRecompilesInExplicitIo() throws Exception {
        final String previousInputRoot = inputRoot;
        final String previousReadMode = configuration.getBatchReadMode().getName();
        inputRoot = root;
        try {
            for (String readMode : new String[]{"io", "direct_io"}) {
                node1.setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, readMode);
                assertMemoryLeak(() -> {
                    try (
                            PGServer server = createPGServer(1);
                            WorkerPool workerPool = server.getWorkerPool()
                    ) {
                        workerPool.start(LOG);
                        try (Connection simpleConn = getConnection(server.getPort(), true, true);
                             Connection extConn = getConnection(server.getPort(), false, true)) {
                            final String tableX = "x_" + readMode;
                            final String tableY = "y_" + readMode;
                            simpleConn.prepareStatement("CREATE TABLE " + tableX + " AS (SELECT 1 id_x, timestamp_sequence(0, 10_000) AS ts FROM long_sequence(1))").execute();
                            simpleConn.prepareStatement("CREATE TABLE " + tableY + " AS (SELECT 2 id_y, 'foobar' str, timestamp_sequence(1, 10_000) AS ts FROM long_sequence(1))").execute();

                            try (
                                    Path path = new Path();
                                    PartitionDescriptor descriptor = new PartitionDescriptor();
                                    TableReader readerX = engine.getReader(tableX);
                                    TableReader readerY = engine.getReader(tableY)
                            ) {
                                final String fileName = "recomp_" + readMode + ".parquet";
                                path.of(root).concat(fileName).$();
                                PartitionEncoder.populateFromTableReader(readerX, descriptor, 0);
                                PartitionEncoder.encode(descriptor, path);

                                // 1. Simple query protocol: warm select cache with SELECT * and SELECT id_x.
                                final String starSql = "SELECT * FROM read_parquet('" + fileName + "')";
                                final String colSql = "SELECT id_x FROM read_parquet('" + fileName + "')";
                                final String tsSql = "SELECT ts FROM read_parquet('" + fileName + "')";
                                try (PreparedStatement ps = simpleConn.prepareStatement(starSql);
                                     ResultSet rs = ps.executeQuery()) {
                                    sink.clear();
                                    assertResultSet(
                                            """
                                                    id_x[INTEGER],ts[TIMESTAMP]
                                                    1,1970-01-01 00:00:00.0
                                                    """,
                                            sink,
                                            rs
                                    );
                                }
                                try (PreparedStatement ps = simpleConn.prepareStatement(colSql);
                                     ResultSet rs = ps.executeQuery()) {
                                    sink.clear();
                                    assertResultSet(
                                            """
                                                    id_x[INTEGER]
                                                    1
                                                    """,
                                            sink,
                                            rs
                                    );
                                }

                                // 2. Extended protocol: warm tasCache with SELECT ts and hold a named prepared
                                // statement for SELECT ts (compatible schema) and SELECT * (incompatible schema).
                                try (PreparedStatement extTs = extConn.prepareStatement(tsSql);
                                     PreparedStatement extStar = extConn.prepareStatement(starSql)) {
                                    // Trigger server-side named preparation (>= prepareThreshold=5).
                                    for (int i = 0; i < 5; i++) {
                                        try (ResultSet rs = extTs.executeQuery()) {
                                            sink.clear();
                                            assertResultSet(
                                                    """
                                                            ts[TIMESTAMP]
                                                            1970-01-01 00:00:00.0
                                                            """,
                                                    sink,
                                                    rs
                                            );
                                        }
                                        try (ResultSet rs = extStar.executeQuery()) {
                                            sink.clear();
                                            assertResultSet(
                                                    """
                                                            id_x[INTEGER],ts[TIMESTAMP]
                                                            1,1970-01-01 00:00:00.0
                                                            """,
                                                    sink,
                                                    rs
                                            );
                                        }
                                    }

                                    // Replace file with new schema (id_y, str, ts).
                                    engine.getConfiguration().getFilesFacade().remove(path.$());
                                    PartitionEncoder.populateFromTableReader(readerY, descriptor, 0);
                                    PartitionEncoder.encode(descriptor, path);

                                    // Simple protocol SELECT * recompiles and returns new schema & rows.
                                    try (PreparedStatement ps = simpleConn.prepareStatement(starSql);
                                         ResultSet rs = ps.executeQuery()) {
                                        sink.clear();
                                        assertResultSet(
                                                """
                                                        id_y[INTEGER],str[VARCHAR],ts[TIMESTAMP]
                                                        2,foobar,1970-01-01 00:00:00.000001
                                                        """,
                                                sink,
                                                rs
                                        );
                                    }

                                    // Simple protocol SELECT id_x recompiles and reports Invalid column, keeping connection alive.
                                    try (PreparedStatement ps = simpleConn.prepareStatement(colSql)) {
                                        ps.executeQuery();
                                        Assert.fail("expected Invalid column error after schema drop");
                                    } catch (SQLException e) {
                                        TestUtils.assertContains(e.getMessage(), "Invalid column: id_x");
                                    }

                                    // Extended named prepared statement with compatible output schema (SELECT ts) recompiles cleanly.
                                    try (ResultSet rs = extTs.executeQuery()) {
                                        sink.clear();
                                        assertResultSet(
                                                """
                                                        ts[TIMESTAMP]
                                                        1970-01-01 00:00:00.000001
                                                        """,
                                                sink,
                                                rs
                                        );
                                    }

                                    // Extended named prepared statement whose output schema changed gets SQLSTATE 0A000
                                    // ("cached plan must not change result type") from settleOpen recompile rather than
                                    // raw TableReferenceOutOfDateException, so pgjdbc transparently re-prepares and succeeds.
                                    try (ResultSet rs = extStar.executeQuery()) {
                                        sink.clear();
                                        assertResultSet(
                                                """
                                                        id_y[INTEGER],str[VARCHAR],ts[TIMESTAMP]
                                                        2,foobar,1970-01-01 00:00:00.000001
                                                        """,
                                                sink,
                                                rs
                                        );
                                    }
                                }
                            }
                        }
                    }
                });
            }
        } finally {
            node1.setProperty(PropertyKey.CAIRO_SQL_BATCH_READ_MODE, previousReadMode);
            inputRoot = previousInputRoot;
        }
    }
}
