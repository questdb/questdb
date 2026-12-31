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

package io.questdb.test.cutlass.qwp;

import io.questdb.PropertyKey;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.sql.PartitionFrameCursorFactory;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.client.Query;
import io.questdb.client.QueryException;
import io.questdb.client.QuestDB;
import io.questdb.client.cutlass.qwp.client.QwpColumnBatch;
import io.questdb.client.cutlass.qwp.client.QwpColumnBatchHandler;
import io.questdb.client.cutlass.qwp.client.QwpQueryClient;
import io.questdb.client.cutlass.qwp.client.QwpQueryDetails;
import io.questdb.client.cutlass.qwp.client.QwpQueryOptions;
import io.questdb.client.std.bytes.DirectByteSequence;
import io.questdb.cutlass.qwp.codec.QwpEgressMsgKind;
import io.questdb.cutlass.qwp.protocol.QwpConstants;
import io.questdb.cutlass.qwp.server.egress.QwpEgressUpgradeProcessor;
import io.questdb.griffin.CompiledQuery;
import io.questdb.griffin.engine.table.parquet.PartitionDescriptor;
import io.questdb.griffin.engine.table.parquet.PartitionEncoder;
import io.questdb.jit.JitUtil;
import io.questdb.std.LongList;
import io.questdb.std.Numbers;
import io.questdb.std.str.Path;
import io.questdb.test.TestServerMain;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.util.Arrays;

/**
 * The query-details flags of {@code QUERY_REQUEST} through the pinned
 * {@code java-questdb-client}: its {@link QwpQueryOptions} put them on the wire
 * and its handler callbacks and {@link QueryException} receive what the server
 * answers. Checked against independent oracles: SQL {@code LIMIT} and the full
 * result for row windows and counts, /exec on the same server for error
 * positions and JIT use, and length() for the BINARY values a query gets
 * without their bytes. {@link QwpEgressQueryDetailsWireTest} pins the frames
 * byte by byte.
 */
public class QwpEgressQueryDetailsClientTest extends AbstractQwpQueryDetailsTest {

    @Test
    public void testClientConstantsMatchServer() {
        Assert.assertEquals(QwpEgressMsgKind.CAP_QUERY_DETAILS,
                io.questdb.client.cutlass.qwp.client.QwpEgressMsgKind.CAP_QUERY_DETAILS);
        Assert.assertEquals(QwpEgressMsgKind.CAP_QUERY_TIMEOUT,
                io.questdb.client.cutlass.qwp.client.QwpEgressMsgKind.CAP_QUERY_TIMEOUT);
        Assert.assertEquals(QwpEgressMsgKind.QUERY_FLAG_TIMEOUT,
                io.questdb.client.cutlass.qwp.client.QwpEgressMsgKind.QUERY_FLAG_TIMEOUT);
        Assert.assertEquals(QwpEgressMsgKind.QUERY_FLAG_ERROR_POSITION,
                io.questdb.client.cutlass.qwp.client.QwpEgressMsgKind.QUERY_FLAG_ERROR_POSITION);
        Assert.assertEquals(QwpEgressMsgKind.QUERY_FLAG_STATS,
                io.questdb.client.cutlass.qwp.client.QwpEgressMsgKind.QUERY_FLAG_STATS);
        Assert.assertEquals(QwpEgressMsgKind.QUERY_FLAG_COUNT_ROWS,
                io.questdb.client.cutlass.qwp.client.QwpEgressMsgKind.QUERY_FLAG_COUNT_ROWS);
        Assert.assertEquals(QwpEgressMsgKind.QUERY_FLAG_SKIP_ROWS,
                io.questdb.client.cutlass.qwp.client.QwpEgressMsgKind.QUERY_FLAG_SKIP_ROWS);
        Assert.assertEquals(QwpEgressMsgKind.QUERY_FLAG_MAX_ROWS,
                io.questdb.client.cutlass.qwp.client.QwpEgressMsgKind.QUERY_FLAG_MAX_ROWS);
        Assert.assertEquals(QwpEgressMsgKind.QUERY_FLAG_DESIGNATED_TIMESTAMP,
                io.questdb.client.cutlass.qwp.client.QwpEgressMsgKind.QUERY_FLAG_DESIGNATED_TIMESTAMP);
        Assert.assertEquals(QwpEgressMsgKind.NO_DESIGNATED_TIMESTAMP,
                io.questdb.client.cutlass.qwp.client.QwpEgressMsgKind.NO_DESIGNATED_TIMESTAMP);
        Assert.assertEquals(QwpEgressMsgKind.QUERY_FLAG_OMIT_BINARY_VALUES,
                io.questdb.client.cutlass.qwp.client.QwpEgressMsgKind.QUERY_FLAG_OMIT_BINARY_VALUES);
        Assert.assertEquals(QwpEgressMsgKind.QUERY_FLAG_SERVICE_ACCOUNT,
                io.questdb.client.cutlass.qwp.client.QwpEgressMsgKind.QUERY_FLAG_SERVICE_ACCOUNT);
        Assert.assertEquals(QwpEgressMsgKind.QUERY_FLAG_VARIABLES,
                io.questdb.client.cutlass.qwp.client.QwpEgressMsgKind.QUERY_FLAG_VARIABLES);
        Assert.assertEquals(QwpEgressMsgKind.ERROR_SOURCE_SQL,
                io.questdb.client.cutlass.qwp.client.QwpEgressMsgKind.ERROR_SOURCE_SQL);
        Assert.assertEquals(QwpEgressMsgKind.ERROR_SOURCE_VARIABLES,
                io.questdb.client.cutlass.qwp.client.QwpEgressMsgKind.ERROR_SOURCE_VARIABLES);
        Assert.assertEquals(QwpEgressMsgKind.NO_ERROR_POSITION,
                io.questdb.client.cutlass.qwp.client.QwpEgressMsgKind.NO_ERROR_POSITION);
        Assert.assertEquals(QwpEgressMsgKind.STATS_FLAG_JIT_COMPILED,
                io.questdb.client.cutlass.qwp.client.QwpEgressMsgKind.STATS_FLAG_JIT_COMPILED);
    }

    @Test
    public void testDesignatedTimestampMatchesExec() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (TestServerMain serverMain = startFragmented();
                 QwpQueryClient client = newClient()) {
                client.connect();
                createWindowTable(serverMain, 10);
                // the designated timestamp between other columns, at nanosecond precision
                serverMain.execute("CREATE TABLE qd_ns (s SYMBOL, ts TIMESTAMP_NS, v DOUBLE) TIMESTAMP(ts) PARTITION BY DAY WAL");
                serverMain.execute("INSERT INTO qd_ns SELECT (x % 3)::SYMBOL, (x * 1_000)::TIMESTAMP_NS, x * 1.5 FROM long_sequence(10)");
                serverMain.awaitTable("qd_ns");
                final String[] queries = {
                        "SELECT * FROM qd_window",
                        "SELECT ts, x FROM qd_window",
                        "SELECT x FROM qd_window",
                        "SELECT x FROM long_sequence(3)",
                        "SELECT * FROM qd_ns",
                        "SELECT * FROM qd_ns WHERE s = '1' ORDER BY ts DESC",
                        "SELECT ts, count() FROM qd_window SAMPLE BY 1s",
                        "SELECT * FROM qd_window a ASOF JOIN qd_window b",
                        // an empty result
                        "SELECT * FROM qd_window WHERE x < 0",
                };
                final QwpQueryOptions[] optionSets = {
                        new QwpQueryOptions().designatedTimestamp(true),
                        new QwpQueryOptions().designatedTimestamp(true).countRows(true).stats(true).skipRows(1).maxRows(2),
                };
                for (String sql : queries) {
                    final int expected = execDesignatedTimestamp(sql);
                    for (QwpQueryOptions options : optionSets) {
                        final SchemaCollector c = new SchemaCollector();
                        client.execute(sql, c, options);
                        final String msg = sql + ", " + options;
                        Assert.assertEquals(msg, 1, c.endCount);
                        Assert.assertTrue(msg, c.hasDesignatedTimestampIndex);
                        Assert.assertEquals(msg, expected, c.designatedTimestampIndex);
                        Assert.assertEquals(msg, options.isRowCountRequested(), c.hasRowCount);
                        if (expected != QwpEgressMsgKind.NO_DESIGNATED_TIMESTAMP && c.wireTypes != null) {
                            // the index names a timestamp column of the schema the client decoded
                            final byte wireType = c.wireTypes[expected];
                            Assert.assertTrue(msg + ", column " + c.names[expected],
                                    wireType == QwpConstants.TYPE_TIMESTAMP || wireType == QwpConstants.TYPE_TIMESTAMP_NANOS);
                        }
                    }
                }
                // a query that does not ask, a statement and an error report none
                final SchemaCollector plain = new SchemaCollector();
                client.execute("SELECT * FROM qd_window", plain, new QwpQueryOptions().stats(true));
                Assert.assertEquals(1, plain.endCount);
                Assert.assertTrue(plain.hasStats);
                Assert.assertFalse(plain.hasDesignatedTimestampIndex);
                Assert.assertEquals(QwpEgressMsgKind.NO_DESIGNATED_TIMESTAMP, plain.designatedTimestampIndex);

                final SchemaCollector insert = new SchemaCollector();
                client.execute("INSERT INTO qd_window VALUES (10, 10::TIMESTAMP)", insert,
                        new QwpQueryOptions().designatedTimestamp(true));
                Assert.assertEquals(1, insert.execDoneCount);
                Assert.assertFalse(insert.hasDesignatedTimestampIndex);

                // QUERY_ERROR carries no details: QwpEgressQueryDetailsWireTest checks that the
                // frame ends without the trailer
                final SchemaCollector failed = new SchemaCollector();
                client.execute("SELECT x FROM qd_missing", failed, new QwpQueryOptions().designatedTimestamp(true));
                Assert.assertEquals(1, failed.errorCount);
                Assert.assertEquals(0, failed.endCount);

                // through the pooled facade, which copies the options
                try (QuestDB db = QuestDB.connect("ws::addr=127.0.0.1:" + HTTP_PORT
                        + ";sender_pool_min=0;query_pool_min=1;query_pool_max=1;");
                     Query q = db.borrowQuery()) {
                    final SchemaCollector viaFacade = new SchemaCollector();
                    q.sql("SELECT * FROM qd_ns")
                            .options(new QwpQueryOptions().designatedTimestamp(true))
                            .handler(viaFacade)
                            .submit()
                            .await();
                    Assert.assertTrue(viaFacade.hasDesignatedTimestampIndex);
                    Assert.assertEquals(execDesignatedTimestamp("SELECT * FROM qd_ns"), viaFacade.designatedTimestampIndex);
                    Assert.assertEquals("ts", viaFacade.names[viaFacade.designatedTimestampIndex]);
                }
            }
        });
    }

    @Test
    public void testErrorPositionMatchesExec() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (TestServerMain serverMain = startFragmented();
                 QwpQueryClient client = newClient()) {
                client.connect();
                Assert.assertEquals(QwpEgressMsgKind.CAP_QUERY_DETAILS,
                        client.getServerInfo().getCapabilities() & QwpEgressMsgKind.CAP_QUERY_DETAILS);
                createWindowTable(serverMain, 10);
                serverMain.execute("CREATE TABLE qd_arr (a DOUBLE[], b DOUBLE[])");
                serverMain.execute("INSERT INTO qd_arr VALUES (ARRAY[1.0, 2.0], ARRAY[1.0, 2.0, 3.0])");
                // {sql, status, bare message, position}
                final Object[][] cases = {
                        {"SELECT x FROM qd_missing", QwpConstants.STATUS_PARSE_ERROR,
                                "table does not exist [table=qd_missing]", 14},
                        {"SELECT nope FROM qd_window", QwpConstants.STATUS_PARSE_ERROR, "Invalid column: nope", 7},
                        // a non-SELECT that fails at execution
                        {"DROP TABLE qd_missing", QwpConstants.STATUS_PARSE_ERROR,
                                "table does not exist [table=qd_missing]", 11},
                        // a runtime error raised while the rows stream
                        {"SELECT a + b FROM qd_arr", QwpConstants.STATUS_INTERNAL_ERROR,
                                "arrays have incompatible shapes [leftShape=[2], rightShape=[3]]", 7},
                        // the position counts chars, not UTF-8 bytes
                        {"SELECT 'é€\uD83D\uDE00' s FROM qd_missing", QwpConstants.STATUS_PARSE_ERROR,
                                "table does not exist [table=qd_missing]", 21},
                };
                final QwpQueryOptions withPosition = new QwpQueryOptions().errorPosition(true);
                for (Object[] c : cases) {
                    final String sql = (String) c[0];
                    final Collector withPos = new Collector();
                    client.execute(sql, withPos, withPosition);
                    Assert.assertEquals(sql, 1, withPos.errorCount);
                    Assert.assertEquals(sql, (byte) c[1], withPos.errorStatus);
                    Assert.assertEquals(sql, c[2], withPos.errorMessage);
                    Assert.assertEquals(sql, (int) c[3], withPos.errorPosition);
                    Assert.assertEquals(sql, execPosition(sql), withPos.errorPosition);

                    // without the option, the message keeps the [n] prefix of the
                    // baseline frame and the callback gets no position
                    final Collector plain = new Collector();
                    client.execute(sql, plain);
                    Assert.assertEquals(sql, 1, plain.errorCount);
                    TestUtils.assertContains(plain.errorMessage, "] " + c[2]);
                    Assert.assertTrue(sql, plain.errorMessage.startsWith("["));
                    Assert.assertEquals(sql, QwpEgressMsgKind.NO_ERROR_POSITION, plain.errorPosition);
                }
                final Collector plain = new Collector();
                client.execute("SELECT x FROM qd_missing", plain);
                Assert.assertEquals("[14] table does not exist [table=qd_missing]", plain.errorMessage);
            }
        });
    }

    @Test
    public void testFacadeQueryOptions() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (TestServerMain serverMain = startFragmented()) {
                createWindowTable(serverMain, 100);
                try (QuestDB db = QuestDB.connect("ws::addr=127.0.0.1:" + HTTP_PORT
                        + ";sender_pool_min=0;query_pool_min=1;query_pool_max=1;");
                     Query q = db.borrowQuery()) {
                    final Collector page = new Collector();
                    q.sql("SELECT x FROM qd_window ORDER BY ts DESC")
                            .options(new QwpQueryOptions().skipRows(10).maxRows(5).countRows(true).stats(true))
                            .handler(page)
                            .submit()
                            .await();
                    assertSequence(page.longs, 89, -1, 5);
                    Assert.assertEquals(5, page.totalRows);
                    Assert.assertEquals(100, page.rowCount);
                    Assert.assertTrue(page.hasStats);

                    q.sql("SELECT nope FROM qd_window")
                            .options(new QwpQueryOptions().errorPosition(true))
                            .handler(new Collector());
                    try {
                        q.submit().await();
                        Assert.fail("the query must fail");
                    } catch (QueryException e) {
                        Assert.assertEquals(QwpConstants.STATUS_PARSE_ERROR, e.getStatus());
                        Assert.assertEquals("Invalid column: nope", e.getMessage());
                        Assert.assertEquals(7, e.getPosition());
                    }
                }
            }
        });
    }

    @Test
    public void testOmitBinaryValuesAcrossQueryShapes() throws Exception {
        // Each non-NULL BINARY value arrives empty and each NULL as NULL, as
        // length() tells them apart: through the page frames of parquet and
        // native partitions and of a column top, forwards and backwards, through
        // RecordCursors, and through a row window. The rows are those of the same
        // query without the option, which gets the values in full.
        TestUtils.assertMemoryLeak(() -> {
            try (TestServerMain serverMain = startFragmented();
                 QwpQueryClient client = QwpQueryClient.fromConfig("ws::addr=127.0.0.1:" + HTTP_PORT + ";max_batch_rows=64;")) {
                client.connect();
                // 1_000 rows, 400 a day; b mixes NULLs, empty values and values of up
                // to 100 bytes, and b2, added after the first 500 rows, is NULL up to
                // them; the first day becomes a parquet partition
                final String values = "CASE WHEN x % 7 = 0 THEN from_base64('') ELSE rnd_bin(1, 100, 3) END";
                serverMain.execute("CREATE TABLE qd_bin (id LONG, b BINARY, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                serverMain.execute("INSERT INTO qd_bin SELECT x, " + values + ", ((x - 1) * 216_000_000)::TIMESTAMP "
                        + "FROM long_sequence(500)");
                serverMain.awaitTable("qd_bin");
                serverMain.execute("ALTER TABLE qd_bin ADD COLUMN b2 BINARY");
                serverMain.execute("INSERT INTO qd_bin SELECT x + 500, " + values + ", ((x + 499) * 216_000_000)::TIMESTAMP, "
                        + "rnd_bin(1, 50, 2) FROM long_sequence(500)");
                serverMain.awaitTable("qd_bin");
                serverMain.execute("ALTER TABLE qd_bin CONVERT PARTITION TO PARQUET WHERE ts < '1970-01-02'");
                serverMain.awaitTable("qd_bin");
                serverMain.assertSql("SELECT count() FROM table_partitions('qd_bin') WHERE isParquet", "count\n1\n");

                // what length() reads of b and b2 by id, -1 for NULL
                final LongList lengthsOfB = new LongList();
                final LongList lengthsOfB2 = new LongList();
                client.execute("SELECT length(b), length(b2) FROM qd_bin ORDER BY id", new QwpColumnBatchHandler() {
                    @Override
                    public void onBatch(QwpColumnBatch batch) {
                        for (int row = 0; row < batch.getRowCount(); row++) {
                            lengthsOfB.add(batch.getLongValue(0, row));
                            lengthsOfB2.add(batch.getLongValue(1, row));
                        }
                    }

                    @Override
                    public void onEnd(long totalRows) {
                    }

                    @Override
                    public void onError(byte status, String message) {
                        Assert.fail("oracle query failed: " + message);
                    }
                });
                Assert.assertEquals(1_000, lengthsOfB.size());
                // b holds NULLs, empty values and values with bytes; b2 is NULL up to
                // id 500, its column top, then holds NULLs and values with bytes
                final int[] kinds = new int[5];
                for (int i = 0; i < 1_000; i++) {
                    final long lengthOfB = lengthsOfB.getQuick(i);
                    final long lengthOfB2 = lengthsOfB2.getQuick(i);
                    kinds[lengthOfB == -1 ? 0 : lengthOfB == 0 ? 1 : 2]++;
                    if (i < 500) {
                        Assert.assertEquals(-1, lengthOfB2);
                    } else {
                        kinds[lengthOfB2 == -1 ? 3 : 4]++;
                    }
                }
                for (int kind : kinds) {
                    Assert.assertTrue(Arrays.toString(kinds), kind > 0);
                }

                // {sql, the source column of each BINARY column after the id}
                final String[][] shapes = {
                        // page frames: parquet and native partitions, a column top, backwards
                        {"SELECT id, b FROM qd_bin", "b"},
                        {"SELECT id, b2 FROM qd_bin", "b2"},
                        {"SELECT id, b, b2 FROM qd_bin ORDER BY ts DESC", "b", "b2"},
                        // RecordCursors: a filter, a sort, a LIMIT, a function, a join,
                        // UNION ALL, a CTE, and an empty result
                        {"SELECT id, b FROM qd_bin WHERE id % 3 = 0", "b"},
                        {"SELECT id, b2 FROM qd_bin ORDER BY id DESC", "b2"},
                        {"SELECT id, b2 FROM qd_bin LIMIT -100", "b2"},
                        {"SELECT id, CASE WHEN id > 0 THEN b END FROM qd_bin", "b"},
                        {"SELECT a.id, a.b, z.b2 FROM qd_bin a JOIN qd_bin z ON a.id = z.id", "b", "b2"},
                        {"SELECT id, b FROM qd_bin WHERE id <= 10 UNION ALL SELECT id, b FROM qd_bin WHERE id > 990", "b"},
                        {"WITH t AS (SELECT id, b2 FROM qd_bin WHERE id > 450) SELECT * FROM t", "b2"},
                        {"SELECT id, b FROM qd_bin WHERE id < 0", "b"},
                };
                for (String[] shape : shapes) {
                    final String sql = shape[0];
                    final BinaryCollector full = new BinaryCollector();
                    client.execute(sql, full, new QwpQueryOptions());
                    assertBinarySizes(full, shape, lengthsOfB, lengthsOfB2, false);

                    final BinaryCollector omitted = new BinaryCollector();
                    client.execute(sql, omitted, new QwpQueryOptions().omitBinaryValues(true));
                    assertBinarySizes(omitted, shape, lengthsOfB, lengthsOfB2, true);
                    assertLongs(sql, full.ids, omitted.ids);

                    // a row window reads the RecordCursor of a table scan too
                    final BinaryCollector windowed = new BinaryCollector();
                    client.execute(sql, windowed, new QwpQueryOptions().omitBinaryValues(true).skipRows(3).maxRows(20).countRows(true));
                    assertBinarySizes(windowed, shape, lengthsOfB, lengthsOfB2, true);
                    final LongList windowIds = new LongList();
                    final int rows = full.ids.size();
                    windowIds.add(full.ids, Math.min(3, rows), Math.min(23, rows));
                    assertLongs(sql, windowIds, windowed.ids);
                    Assert.assertEquals(sql, rows, windowed.rowCount);
                }

                // through the pooled facade, which copies the options
                try (QuestDB db = QuestDB.connect("ws::addr=127.0.0.1:" + HTTP_PORT
                        + ";sender_pool_min=0;query_pool_min=1;query_pool_max=1;");
                     Query q = db.borrowQuery()) {
                    final BinaryCollector viaFacade = new BinaryCollector();
                    q.sql(shapes[0][0])
                            .options(new QwpQueryOptions().omitBinaryValues(true))
                            .handler(viaFacade)
                            .submit()
                            .await();
                    assertBinarySizes(viaFacade, shapes[0], lengthsOfB, lengthsOfB2, true);
                    Assert.assertEquals(1_000, viaFacade.ids.size());
                }
            }
        });
    }

    @Test
    public void testOmitBinaryValuesKeepsNullsOfFunctions() throws Exception {
        // rnd_bin() decides which of its values are NULL as it produces them,
        // while length() reads every one of them as 16 bytes long: each NULL
        // arrives as NULL, and each other value empty, or with its 16 bytes
        // without the option. Half of the 1_000 values are NULL.
        TestUtils.assertMemoryLeak(() -> {
            try (TestServerMain ignored = startFragmented();
                 QwpQueryClient client = newClient()) {
                client.connect();
                for (boolean isOmitted : new boolean[]{true, false}) {
                    final BinaryCollector c = new BinaryCollector();
                    client.execute("SELECT x, rnd_bin(16, 16, 1) FROM long_sequence(1_000)", c,
                            new QwpQueryOptions().omitBinaryValues(isOmitted));
                    final String msg = "omitted=" + isOmitted;
                    Assert.assertEquals(msg, 1, c.endCount);
                    assertSequence(c.ids, 1, 1, 1_000);
                    int nulls = 0;
                    for (int i = 0; i < 1_000; i++) {
                        final long size = c.sizes.getQuick(i);
                        if (size == -1) {
                            nulls++;
                        } else {
                            Assert.assertEquals(msg, isOmitted ? 0 : 16, size);
                        }
                    }
                    Assert.assertTrue(msg + ", NULLs: " + nulls, nulls > 0 && nulls < 1_000);
                }
            }
        });
    }

    @Test
    public void testOmitBinaryValuesStreamsRowsLargerThanSendBuffer() throws Exception {
        // A row whose BINARY value does not fit the send buffer fails the query,
        // unless the query leaves the BINARY values out: then the rows go out.
        TestUtils.assertMemoryLeak(() -> {
            // the egress handshake needs about 131 KB of send buffer, see
            // QwpEgressWideSchemaBatchCapTest; a 256 KiB value overflows 160 KiB
            try (TestServerMain serverMain = startFragmented(PropertyKey.HTTP_SEND_BUFFER_SIZE.getEnvVarName(), "163840");
                 QwpQueryClient client = newClient()) {
                client.connect();
                serverMain.execute("CREATE TABLE qd_big (id LONG, b BINARY, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                serverMain.execute("INSERT INTO qd_big SELECT x, rnd_bin(262_144, 262_144, 0), x::TIMESTAMP FROM long_sequence(3)");
                serverMain.awaitTable("qd_big");
                serverMain.assertSql("SELECT sum(length(b)) FROM qd_big", "sum\n786432\n");

                final BinaryCollector full = new BinaryCollector();
                client.execute("SELECT id, b FROM qd_big", full, new QwpQueryOptions());
                Assert.assertEquals(1, full.errorCount);
                Assert.assertEquals(QwpConstants.STATUS_LIMIT_EXCEEDED, full.errorStatus);
                TestUtils.assertContains(full.errorMessage, "single row exceeds send buffer");
                Assert.assertEquals(0, full.ids.size());

                final BinaryCollector omitted = new BinaryCollector();
                client.execute("SELECT id, b FROM qd_big", omitted, new QwpQueryOptions().omitBinaryValues(true));
                Assert.assertEquals(omitted.errorMessage, 0, omitted.errorCount);
                Assert.assertEquals(1, omitted.endCount);
                assertSequence(omitted.ids, 1, 1, 3);
                assertSequence(omitted.sizes, 0, 0, 3);
            }
        });
    }

    @Test
    public void testRowWindowAndCountMatchSqlLimit() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (TestServerMain serverMain = startFragmented();
                 QwpQueryClient client = QwpQueryClient.fromConfig("ws::addr=127.0.0.1:" + HTTP_PORT + ";max_batch_rows=64;")) {
                client.connect();
                createWindowTable(serverMain, 1_000);
                final String[] queries = {
                        "SELECT x FROM qd_window",
                        "SELECT x FROM qd_window WHERE x % 3 = 0",
                        "SELECT x FROM qd_window ORDER BY ts DESC",
                        "SELECT x % 37 k FROM qd_window GROUP BY k ORDER BY k",
                };
                final long[][] windows = {
                        {0, 10}, {10, 10}, {0, 0}, {995, 10}, {329, 1}, {5_000, 1},
                        {0, Long.MAX_VALUE}, {17, Long.MAX_VALUE}, {Long.MAX_VALUE, 1},
                };
                for (String sql : queries) {
                    final Collector all = new Collector();
                    client.execute(sql, all);
                    final long count = all.longs.size();
                    for (long[] w : windows) {
                        final long skip = w[0];
                        final long max = w[1];
                        final String msg = sql + " [skip=" + skip + ", max=" + max + ']';
                        final LongList limited = new LongList();
                        if (max > 0 && skip < count) {
                            final Collector oracle = new Collector();
                            client.execute("SELECT * FROM (" + sql + ") LIMIT " + skip + ", "
                                    + (skip + Math.min(max, count - skip)), oracle);
                            limited.add(oracle.longs);
                        }
                        final Collector windowed = new Collector();
                        client.execute(sql, windowed, new QwpQueryOptions().skipRows(skip).maxRows(max).countRows(true));
                        TestUtils.assertEquals(limited, windowed.longs);
                        Assert.assertEquals(msg, limited.size(), windowed.totalRows);
                        Assert.assertTrue(msg, windowed.hasRowCount);
                        Assert.assertEquals(msg, count, windowed.rowCount);
                        Assert.assertFalse(msg, windowed.hasStats);
                    }
                }

                // bind variables precede the row window on the wire
                final Collector bound = new Collector();
                client.execute("SELECT x FROM qd_window WHERE x >= $1 AND x < $2",
                        binds -> binds.setLong(0, 100).setLong(1, 200),
                        bound, new QwpQueryOptions().skipRows(95).maxRows(10).countRows(true));
                assertSequence(bound.longs, 195, 1, 5);
                Assert.assertEquals(100, bound.rowCount);
            }
        });
    }

    @Test
    public void testRowWindowsAndFullScansShareCachedFactory() throws Exception {
        // The query cache is on by default, and with one HTTP worker every run of a
        // SQL text gets the factory the previous run put back into the cache. A run
        // with a row window reads it through getCursor() and skipRows(), a run
        // without one through its page frames, so the two alternate on one factory.
        TestUtils.assertMemoryLeak(() -> {
            try (TestServerMain serverMain = startFragmented(
                    PropertyKey.HTTP_WORKER_COUNT.getEnvVarName(), "1",
                    PropertyKey.HTTP_QUERY_CACHE_ENABLED.getEnvVarName(), "true",
                    PropertyKey.HTTP_FROZEN_CLOCK.getEnvVarName(), "false"
            );
                 QwpQueryClient client = QwpQueryClient.fromConfig("ws::addr=127.0.0.1:" + HTTP_PORT + ";max_batch_rows=64;")) {
                client.connect();
                // 1_800 rows ten seconds apart, 360 an hour; y starts at row 500, in
                // hour 1, and is NULL at every 4th row from there
                serverMain.execute("CREATE TABLE qd_cached (x LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY HOUR WAL");
                serverMain.execute("INSERT INTO qd_cached SELECT x - 1, ((x - 1) * 10_000_000)::TIMESTAMP FROM long_sequence(500)");
                serverMain.awaitTable("qd_cached");
                serverMain.execute("ALTER TABLE qd_cached ADD COLUMN y LONG");
                serverMain.execute("INSERT INTO qd_cached SELECT x + 499, ((x + 499) * 10_000_000)::TIMESTAMP, "
                        + "CASE WHEN (x + 499) % 4 = 0 THEN NULL ELSE x + 499 END FROM long_sequence(1_300)");
                serverMain.awaitTable("qd_cached");
                // hour 2, rows 720 to 1_079, also goes to a file for read_parquet(); hours
                // 0 and 1, the column top included, become parquet partitions
                writeParquetFile(serverMain.getEngine(), "qd_cached", 2, "qd_cached.parquet");
                serverMain.execute("ALTER TABLE qd_cached CONVERT PARTITION TO PARQUET WHERE ts < '1970-01-01T02'");
                serverMain.awaitTable("qd_cached");
                serverMain.assertSql("SELECT count() FROM table_partitions('qd_cached') WHERE isParquet", "count\n2\n");

                final LongList x = new LongList();
                final LongList y = new LongList();
                for (int i = 0; i < 1_800; i++) {
                    x.add(i);
                    y.add(i < 500 || i % 4 == 0 ? Numbers.LONG_NULL : i);
                }
                final LongList yDescending = new LongList();
                for (int i = y.size() - 1; i > -1; i--) {
                    yDescending.add(y.getQuick(i));
                }
                final LongList xParquet = new LongList();
                xParquet.add(x, 720, 1_080);
                final LongList yParquet = new LongList();
                yParquet.add(y, 720, 1_080);

                // {skip_rows, max_rows}: windows across the parquet hours, the column top,
                // the switch to native partitions and the ends of the result
                final long[][] windows = {
                        {0, 10}, {355, 10}, {495, 10}, {715, 10}, {1_075, 10}, {1_295, 10}, {1_795, 10},
                        {2_000, 5}, {0, 0}, {17, Long.MAX_VALUE},
                };
                assertWindowsAndFullScansAlternate(serverMain, client, "SELECT y FROM qd_cached",
                        PartitionFrameCursorFactory.ORDER_ASC, y, windows, true);
                assertWindowsAndFullScansAlternate(serverMain, client, "SELECT y FROM qd_cached ORDER BY ts DESC",
                        PartitionFrameCursorFactory.ORDER_DESC, yDescending, windows, false);
                // read_parquet() shares one page-frame cursor between its two read paths
                assertWindowsAndFullScansAlternate(serverMain, client, "SELECT x FROM read_parquet('qd_cached.parquet')",
                        PartitionFrameCursorFactory.ORDER_ASC, xParquet, windows, true);
                assertWindowsAndFullScansAlternate(serverMain, client, "SELECT y FROM read_parquet('qd_cached.parquet')",
                        PartitionFrameCursorFactory.ORDER_ASC, yParquet, windows, false);
            }
        });
    }

    @Test
    public void testStatsWithFrozenClock() throws Exception {
        // A frozen HTTP clock makes every duration 0, so the reported values are
        // fully known; the JIT flag matches the explain of /exec.
        TestUtils.assertMemoryLeak(() -> {
            try (TestServerMain serverMain = startFragmented(PropertyKey.HTTP_FROZEN_CLOCK.getEnvVarName(), "true");
                 QwpQueryClient client = newClient()) {
                client.connect();
                createWindowTable(serverMain, 1_000);
                final QwpQueryOptions stats = new QwpQueryOptions().stats(true);
                boolean isAnyJit = false;
                for (String sql : new String[]{"SELECT x FROM qd_window WHERE x > 500", "SELECT x FROM qd_window"}) {
                    final Collector select = new Collector();
                    client.execute(sql, select, stats);
                    assertFrozenStats(sql, select, isJitCompiledOnExec(sql));
                    Assert.assertFalse(sql, select.hasRowCount);
                    isAnyJit |= select.isJitCompiled;
                }
                Assert.assertEquals(JitUtil.isJitSupported(), isAnyJit);

                final Collector insert = new Collector();
                client.execute("INSERT INTO qd_window VALUES (1_000, 1_000::TIMESTAMP)", insert,
                        new QwpQueryOptions().stats(true).countRows(true).maxRows(1));
                Assert.assertEquals(CompiledQuery.INSERT, insert.opType);
                Assert.assertEquals(1, insert.rowsAffected);
                Assert.assertFalse("statements without rows report no count", insert.hasRowCount);
                assertFrozenStats("INSERT", insert, false);

                final Collector ddl = new Collector();
                client.execute("CREATE TABLE qd_other (x LONG)", ddl, stats);
                Assert.assertEquals(CompiledQuery.CREATE_TABLE, ddl.opType);
                assertFrozenStats("CREATE TABLE", ddl, false);

                // a failed query reports no statistics
                final Collector failed = new Collector();
                client.execute("SELECT x FROM qd_missing", failed, stats);
                Assert.assertEquals(1, failed.errorCount);
                Assert.assertEquals("[14] table does not exist [table=qd_missing]", failed.errorMessage);
                Assert.assertFalse(failed.hasStats);
            }
        });
    }

    /**
     * Asserts the BINARY values {@code c} collected for {@code shape}, whose
     * first element is the SQL and whose others name the source column of each
     * BINARY column: each value NULL where length() of its source column reads
     * -1 for its id, and otherwise empty when {@code isOmitted}, or as long as
     * length() reads.
     */
    private static void assertBinarySizes(
            BinaryCollector c,
            String[] shape,
            LongList lengthsOfB,
            LongList lengthsOfB2,
            boolean isOmitted
    ) {
        final String sql = shape[0];
        Assert.assertEquals(sql + ": " + c.errorMessage, 0, c.errorCount);
        Assert.assertEquals(sql, 1, c.endCount);
        final int columns = shape.length - 1;
        Assert.assertEquals(sql, c.ids.size() * columns, c.sizes.size());
        for (int row = 0, n = c.ids.size(); row < n; row++) {
            final int id = (int) c.ids.getQuick(row);
            for (int k = 0; k < columns; k++) {
                final long length = ("b".equals(shape[k + 1]) ? lengthsOfB : lengthsOfB2).getQuick(id - 1);
                final long expected = length == -1 ? -1 : isOmitted ? 0 : length;
                Assert.assertEquals(sql + " [id=" + id + ", column=" + shape[k + 1] + ", omitted=" + isOmitted + ']',
                        expected, c.sizes.getQuick(row * columns + k));
            }
        }
    }

    private static void assertFrozenStats(String msg, Collector c, boolean isJitCompiled) {
        Assert.assertTrue(msg, c.hasStats);
        Assert.assertEquals(msg, 0, c.compileNanos);
        Assert.assertEquals(msg, 0, c.executeNanos);
        Assert.assertEquals(msg, 0, c.countNanos);
        Assert.assertEquals(msg, 0, c.clientWaitNanos);
        Assert.assertEquals(msg, isJitCompiled, c.isJitCompiled);
    }

    private static void assertSequence(LongList actual, long first, long step, long count) {
        Assert.assertEquals(count, actual.size());
        for (int i = 0; i < count; i++) {
            Assert.assertEquals(first + i * step, actual.getQuick(i));
        }
    }

    /**
     * Runs {@code sql} alternately with and without each of the row windows,
     * starting with a window when {@code isWindowFirst}, and checks each run
     * against {@code rows}, the whole result. Every run after the first must
     * reuse the cached factory, which streams through page frames in
     * {@code pageFrameOrder} when the run has no window.
     */
    private static void assertWindowsAndFullScansAlternate(
            TestServerMain serverMain,
            QwpQueryClient client,
            String sql,
            int pageFrameOrder,
            LongList rows,
            long[][] windows,
            boolean isWindowFirst
    ) throws Exception {
        try (RecordCursorFactory factory = serverMain.getEngine().select(sql, serverMain.getSqlExecutionContext())) {
            Assert.assertEquals(sql, pageFrameOrder, QwpEgressUpgradeProcessor.pageFrameOrder(factory, false));
        }
        final int rowCount = rows.size();
        int run = 0;
        for (int w = 0; w < windows.length; w++) {
            for (int i = 0; i < 2; i++) {
                final boolean isWindow = (i == 0) == isWindowFirst;
                final boolean isCounted = w % 2 == 1;
                final long skip = isWindow ? windows[w][0] : 0;
                final long max = isWindow ? windows[w][1] : Long.MAX_VALUE;
                final QwpQueryOptions options = new QwpQueryOptions().stats(true).countRows(isCounted);
                if (isWindow) {
                    options.skipRows(skip).maxRows(max);
                }
                final Collector c = new Collector();
                client.execute(sql, c, options);

                final String msg = sql + " [run=" + run + (isWindow ? ", skip=" + skip + ", max=" + max : ", no window") + ']';
                Assert.assertEquals(msg + ": " + c.errorMessage, 0, c.errorCount);
                final int lo = (int) Math.min(skip, rowCount);
                final int hi = lo + (int) Math.min(max, rowCount - lo);
                final LongList expected = new LongList();
                expected.add(rows, lo, hi);
                assertLongs(msg, expected, c.longs);
                Assert.assertEquals(msg, hi - lo, c.totalRows);
                Assert.assertEquals(msg, isCounted, c.hasRowCount);
                if (isCounted) {
                    Assert.assertEquals(msg, rowCount, c.rowCount);
                }
                if (run++ == 0) {
                    Assert.assertTrue(msg + " compiles", c.compileNanos > 0);
                } else {
                    Assert.assertEquals(msg + " reuses the cached factory", 0, c.compileNanos);
                }
            }
        }
    }

    private static QwpQueryClient newClient() {
        return QwpQueryClient.fromConfig("ws::addr=127.0.0.1:" + HTTP_PORT + ";");
    }

    /**
     * Writes partition {@code partitionIndex} of {@code tableName} to the parquet
     * file {@code fileName} in the copy input root, where read_parquet() finds it.
     */
    private static void writeParquetFile(CairoEngine engine, String tableName, int partitionIndex, String fileName) {
        final CharSequence inputRoot = engine.getConfiguration().getSqlCopyInputRoot();
        TestUtils.createTestPath(inputRoot);
        try (
                Path path = new Path();
                PartitionDescriptor descriptor = new PartitionDescriptor();
                TableReader reader = engine.getReader(tableName)
        ) {
            PartitionEncoder.populateFromTableReader(reader, descriptor, partitionIndex);
            PartitionEncoder.encode(descriptor, path.of(inputRoot).concat(fileName));
        }
    }

    /**
     * Collects a result of a LONG column followed by BINARY columns: the LONG
     * values, and per row and BINARY column the size of the value the client
     * decoded, -1 for NULL.
     */
    private static final class BinaryCollector implements QwpColumnBatchHandler {
        final LongList ids = new LongList();
        final LongList sizes = new LongList();
        int endCount;
        int errorCount;
        String errorMessage;
        byte errorStatus;
        long rowCount = -1;

        @Override
        public void onBatch(QwpColumnBatch batch) {
            for (int row = 0; row < batch.getRowCount(); row++) {
                ids.add(batch.getLongValue(0, row));
                for (int c = 1; c < batch.getColumnCount(); c++) {
                    final DirectByteSequence value = batch.getBinaryA(c, row);
                    Assert.assertEquals(value == null, batch.isNull(c, row));
                    sizes.add(value == null ? -1 : value.size());
                }
            }
        }

        @Override
        public void onEnd(long totalRows) {
            Assert.fail("the client must call onEnd(requestId, totalRows, details)");
        }

        @Override
        public void onEnd(long requestId, long totalRows, QwpQueryDetails details) {
            endCount++;
            rowCount = details.getRowCount();
        }

        @Override
        public void onError(byte status, String message) {
            Assert.fail("the client must call onError(requestId, status, message, position)");
        }

        @Override
        public void onError(long requestId, byte status, String message, int position) {
            errorCount++;
            errorStatus = status;
            errorMessage = message;
        }
    }

    /**
     * Collects the LONG values of a single-column result, or NULL markers for
     * other column types, and what the detailed terminal callbacks receive.
     */
    private static final class Collector implements QwpColumnBatchHandler {
        final LongList longs = new LongList();
        long clientWaitNanos = -1;
        long compileNanos = -1;
        long countNanos = -1;
        int errorCount;
        String errorMessage;
        int errorPosition;
        byte errorStatus;
        long executeNanos = -1;
        boolean hasRowCount;
        boolean hasStats;
        boolean isJitCompiled;
        short opType = -1;
        long rowCount = -1;
        long rowsAffected = -1;
        long totalRows = -1;

        @Override
        public void onBatch(QwpColumnBatch batch) {
            for (int row = 0; row < batch.getRowCount(); row++) {
                longs.add(batch.isNull(0, row) ? Numbers.LONG_NULL : batch.getLongValue(0, row));
            }
        }

        @Override
        public void onEnd(long totalRows) {
            Assert.fail("the client must call onEnd(requestId, totalRows, details)");
        }

        @Override
        public void onEnd(long requestId, long totalRows, QwpQueryDetails details) {
            this.totalRows = totalRows;
            copy(details);
        }

        @Override
        public void onError(byte status, String message) {
            Assert.fail("the client must call onError(requestId, status, message, position)");
        }

        @Override
        public void onError(long requestId, byte status, String message, int position) {
            errorCount++;
            errorStatus = status;
            errorMessage = message;
            errorPosition = position;
        }

        @Override
        public void onExecDone(long requestId, short opType, long rowsAffected, QwpQueryDetails details) {
            this.opType = opType;
            this.rowsAffected = rowsAffected;
            copy(details);
        }

        private void copy(QwpQueryDetails details) {
            hasRowCount = details.hasRowCount();
            rowCount = details.getRowCount();
            hasStats = details.hasStats();
            compileNanos = details.getCompileNanos();
            executeNanos = details.getExecuteNanos();
            countNanos = details.getCountNanos();
            clientWaitNanos = details.getClientWaitNanos();
            isJitCompiled = details.isJitCompiled();
        }
    }

    /**
     * Collects the column names and wire types of the first batch, which any
     * result shape carries, and what the detailed terminal callbacks receive,
     * without reading the rows.
     */
    private static final class SchemaCollector implements QwpColumnBatchHandler {
        int designatedTimestampIndex = QwpEgressMsgKind.NO_DESIGNATED_TIMESTAMP;
        int endCount;
        int errorCount;
        int execDoneCount;
        boolean hasDesignatedTimestampIndex;
        boolean hasRowCount;
        boolean hasStats;
        String[] names;
        byte[] wireTypes;

        @Override
        public void onBatch(QwpColumnBatch batch) {
            if (names == null) {
                final int columnCount = batch.getColumnCount();
                names = new String[columnCount];
                wireTypes = new byte[columnCount];
                for (int c = 0; c < columnCount; c++) {
                    names[c] = batch.getColumnName(c);
                    wireTypes[c] = batch.getColumnWireType(c);
                }
            }
        }

        @Override
        public void onEnd(long totalRows) {
            Assert.fail("the client must call onEnd(requestId, totalRows, details)");
        }

        @Override
        public void onEnd(long requestId, long totalRows, QwpQueryDetails details) {
            endCount++;
            copy(details);
        }

        @Override
        public void onError(byte status, String message) {
            Assert.fail("the client must call onError(requestId, status, message, position)");
        }

        @Override
        public void onError(long requestId, byte status, String message, int position) {
            errorCount++;
        }

        @Override
        public void onExecDone(long requestId, short opType, long rowsAffected, QwpQueryDetails details) {
            execDoneCount++;
            copy(details);
        }

        private void copy(QwpQueryDetails details) {
            designatedTimestampIndex = details.getDesignatedTimestampIndex();
            hasDesignatedTimestampIndex = details.hasDesignatedTimestampIndex();
            hasRowCount = details.hasRowCount();
            hasStats = details.hasStats();
        }
    }
}
