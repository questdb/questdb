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

package io.questdb.test.cutlass.http;

import io.questdb.DefaultHttpClientConfiguration;
import io.questdb.PropertyKey;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.pool.PoolListener;
import io.questdb.cairo.sql.NoRandomAccessRecordCursor;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cutlass.http.ActiveConnectionTracker;
import io.questdb.cutlass.http.client.HttpClient;
import io.questdb.cutlass.http.client.HttpClientException;
import io.questdb.cutlass.http.client.HttpClientFactory;
import io.questdb.cutlass.http.processors.ExportQueryProcessorState;
import io.questdb.cutlass.parquet.CopyExportRequestTask;
import io.questdb.cutlass.parquet.ParquetExportMode;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.table.CoveringIndexRecordCursorFactory;
import io.questdb.griffin.engine.table.parquet.ParquetEncoding;
import io.questdb.std.CharSequenceObjHashMap;
import io.questdb.std.Files;
import io.questdb.std.FilesFacade;
import io.questdb.std.MemoryTag;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.Os;
import io.questdb.std.Rnd;
import io.questdb.std.Unsafe;
import io.questdb.std.str.DirectUtf8Sink;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.Path;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractBootstrapTest;
import io.questdb.test.AbstractTest;
import io.questdb.test.QueryAssertion;
import io.questdb.test.TestServerMain;
import io.questdb.test.std.TestFilesFacadeImpl;
import io.questdb.test.tools.ParquetTestUtils;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;
import org.junit.AfterClass;
import org.junit.Assert;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import static io.questdb.PropertyKey.DEBUG_FORCE_RECV_FRAGMENTATION_CHUNK_SIZE;
import static io.questdb.test.tools.TestUtils.assertEventually;
import static io.questdb.test.tools.TestUtils.printSqlToString;

public class ExpParquetExportTest extends AbstractBootstrapTest {

    private static String exportRoot;
    private static TestHttpClient testHttpClient;
    private final CharSequenceObjHashMap<String> params = new CharSequenceObjHashMap<>();
    private Rnd rnd;

    @BeforeClass
    public static void setUpStatic() throws Exception {
        AbstractTest.setUpStatic();
        testHttpClient = new TestHttpClient();
        exportRoot = TestUtils.unchecked(() -> temp.newFolder("export").getAbsolutePath());
    }

    @AfterClass
    public static void tearDownStatic() {
        AbstractTest.tearDownStatic();
        Misc.free(testHttpClient);
        assert Unsafe.getMemUsedByTag(MemoryTag.NATIVE_HTTP_CONN) == 0;
    }

    @Before
    public void setUp() {
        super.setUp();
        rnd = TestUtils.generateRandom(LOG);
    }

    @Test
    public void testBasicParquetExport() throws Exception {
        getExportTester()
                .run((engine, sqlExecutionContext) -> {
                    engine.execute("CREATE TABLE basic_parquet_test AS (" +
                            "SELECT x as id, 'test_' || x as name, x * 1.5 as value, timestamp_sequence(0, 1000000L) as ts " +
                            "FROM long_sequence(5)" +
                            ")", sqlExecutionContext);
                    testHttpClient.assertGetParquet("/exp", 1345, "basic_parquet_test");

                    var sink = new StringSink();
                    printSqlToString(engine, sqlExecutionContext, "SELECT id FROM sys.copy_export_log limit 1", sink);
                    int idStart = sink.indexOf("\n") + 1;
                    var copyID = sink.subSequence(idStart, sink.length() - 1);

                    sink.clear();
                    sink.put("tmp_");
                    sink.put(copyID);

                    String copyIDStr = sink.toString();
                    Path path = Path.getThreadLocal(root);
                    path.concat("export");
                    path.concat(copyIDStr);

                    assertEventually(() -> Assert.assertFalse("Temporary export directory was not cleaned up", Files.exists(path.slash$())));
                });
    }

    @Test
    public void testBasics() throws Exception {
        getExportTester()
                .run((_, _) ->
                        testHttpClient.assertGetParquet("/exp", 44690, params, "generate_series(0, '1970-01-02', '1m');"));
    }

    @Test
    public void testConcurrentParquetExports() throws Exception {
        getExportTester()
                .run((engine, sqlExecutionContext) -> {
                    // Create test table
                    engine.execute("CREATE TABLE concurrent_export_test AS (" +
                            "SELECT x as id, 'data_' || x as content, x * 1.5 as value " +
                            "FROM long_sequence(1000)" +
                            ")", sqlExecutionContext);

                    // Single-worker server (see getExportTester()): a few concurrent clients already
                    // exercise export connection handling; more just add scheduling overhead.
                    int threadCount = Os.isLinux() ? 8 : 4;
                    CyclicBarrier barrier = new CyclicBarrier(threadCount);
                    AtomicInteger successCount = new AtomicInteger(0);
                    AtomicInteger errorCount = new AtomicInteger(0);
                    Thread[] threads = new Thread[threadCount];

                    for (int i = 0; i < threadCount; i++) {
                        final int threadId = i;
                        threads[i] = new Thread(() -> {
                            HttpClient client = null;
                            try {
                                barrier.await();
                                client = HttpClientFactory.newPlainTextInstance();
                                HttpClient.Request req = client.newRequest("localhost", 9001);
                                req.GET().url("/exp")
                                        .query("query", "SELECT * FROM concurrent_export_test limit " + (10 * (threadId + 1)))
                                        .query("fmt", "parquet")
                                        .query("filename", "concurrent_test_" + threadId);
                                try (var respHeaders = req.send()) {
                                    respHeaders.await();
                                    TestUtils.assertEquals("200", respHeaders.getStatusCode());
                                    respHeaders.getResponse().discard();
                                }
                                successCount.incrementAndGet();
                            } catch (Exception e) {
                                errorCount.incrementAndGet();
                                LOG.error().$(e).$();
                            } finally {
                                Misc.free(client);
                                Path.clearThreadLocals();
                            }
                        });
                        threads[i].start();
                    }

                    for (Thread thread : threads) {
                        thread.join();
                    }

                    Assert.assertEquals("Expected all concurrent exports to succeed", threadCount, successCount.get());
                    Assert.assertEquals("Expected no errors", 0, errorCount.get());
                });
    }

    @Test
    public void testConcurrentParquetExportsLargeData() throws Exception {
        getExportTester()
                .run((engine, sqlExecutionContext) -> {
                    // Create larger test table
                    engine.execute("CREATE TABLE concurrent_large_test AS (" +
                            "SELECT x as id, 'data_string_' || x as content, x * 2.5 as value, " +
                            "timestamp_sequence(0, 100000L) as ts " +
                            "FROM long_sequence(5000)" +
                            ")", sqlExecutionContext);

                    int threadCount = 4;
                    CyclicBarrier barrier = new CyclicBarrier(threadCount);
                    AtomicInteger successCount = new AtomicInteger(0);
                    Thread[] threads = new Thread[threadCount];

                    for (int i = 0; i < threadCount; i++) {
                        final int threadId = i;
                        threads[i] = new Thread(() -> {
                            HttpClient client = null;
                            try {
                                barrier.await();
                                client = HttpClientFactory.newPlainTextInstance();
                                HttpClient.Request req = client.newRequest("localhost", 9001);
                                req.GET().url("/exp")
                                        .query("query", "SELECT * FROM concurrent_large_test")
                                        .query("fmt", "parquet")
                                        .query("compression_codec", "gzip")
                                        .query("row_group_size", "1000")
                                        .query("filename", "concurrent_large_" + threadId);
                                try (var respHeaders = req.send()) {
                                    respHeaders.await();
                                    TestUtils.assertEquals("200", respHeaders.getStatusCode());
                                    respHeaders.getResponse().discard();
                                }
                                successCount.incrementAndGet();
                            } catch (Exception e) {
                                LOG.error().$(e).$();
                            } finally {
                                Misc.free(client);
                                Path.clearThreadLocals();
                            }
                        });
                        threads[i].start();
                    }

                    for (Thread thread : threads) {
                        thread.join();
                    }

                    Assert.assertEquals("Expected all concurrent large exports to succeed",
                            threadCount, successCount.get());
                });
    }

    @Test
    public void testConcurrentParquetExportsWithCancel() throws Exception {
        getExportTester()
                .run((engine, _) -> {
                    int threadCount = 3;
                    CyclicBarrier barrier = new CyclicBarrier(threadCount);
                    AtomicInteger completedCount = new AtomicInteger(0);
                    Thread[] threads = new Thread[threadCount];

                    for (int i = 0; i < threadCount; i++) {
                        final int threadId = i;
                        threads[i] = new Thread(() -> {
                            HttpClient client = null;
                            try {
                                barrier.await();
                                client = HttpClientFactory.newPlainTextInstance();
                                HttpClient.Request req = client.newRequest("localhost", 9001);
                                req.GET().url("/exp")
                                        .query("query", "generate_series(0, '9999-01-01', '1U')")
                                        .query("fmt", "parquet")
                                        .query("filename", "concurrent_cancel_" + threadId)
                                        .query("row_group_size", "1000");

                                // ExportQueryProcessor registers the export before it sends the response headers.
                                // Disconnecting only once they arrive leaves no request queued on the server, so no
                                // export can start after the wait below finds none active.
                                try (var respHeaders = req.send()) {
                                    respHeaders.await();
                                    TestUtils.assertEquals("200", respHeaders.getStatusCode());
                                }
                                completedCount.incrementAndGet();
                            } catch (Exception e) {
                                LOG.error().$(e).$();
                            } finally {
                                Misc.free(client);
                                Path.clearThreadLocals();
                            }
                        });
                        threads[i].start();
                    }

                    for (Thread thread : threads) {
                        thread.join();
                    }

                    // Wait for all exports to be cancelled
                    int maxWait = 100;
                    for (int i = 0; i < maxWait; i++) {
                        if (engine.getCopyExportContext().getActiveExportId() == -1) {
                            break;
                        }
                        Os.sleep(100);
                    }

                    Assert.assertEquals("Expected all threads to complete", threadCount, completedCount.get());
                    Assert.assertEquals("Expected no active exports after cancellation",
                            -1, engine.getCopyExportContext().getActiveExportId());
                });
    }

    @Test
    public void testConcurrentParquetExportsWithDifferentCompression() throws Exception {
        getExportTester()
                .run((engine, sqlExecutionContext) -> {
                    // Create test table
                    engine.execute("CREATE TABLE concurrent_compression_test AS (" +
                            "SELECT x as id, 'data_' || x as content " +
                            "FROM long_sequence(500)" +
                            ")", sqlExecutionContext);

                    String[] codecs = {"gzip", "snappy", "uncompressed", "zstd"};
                    int threadCount = codecs.length;
                    CyclicBarrier barrier = new CyclicBarrier(threadCount);
                    AtomicInteger successCount = new AtomicInteger(0);
                    Thread[] threads = new Thread[threadCount];

                    for (int i = 0; i < threadCount; i++) {
                        final int threadId = i;
                        final String codec = codecs[i];
                        threads[i] = new Thread(() -> {
                            HttpClient client = null;
                            try {
                                barrier.await();
                                client = HttpClientFactory.newPlainTextInstance();
                                HttpClient.Request req = client.newRequest("localhost", 9001);
                                req.GET().url("/exp")
                                        .query("query", "SELECT * FROM concurrent_compression_test")
                                        .query("fmt", "parquet")
                                        .query("compression_codec", codec)
                                        .query("filename", "concurrent_codec_" + threadId);
                                try (var respHeaders = req.send()) {
                                    respHeaders.await();
                                    TestUtils.assertEquals("200", respHeaders.getStatusCode());
                                    respHeaders.getResponse().discard();
                                }
                                successCount.incrementAndGet();
                            } catch (Exception e) {
                                LOG.error().$(e).$();
                            } finally {
                                Misc.free(client);
                                Path.clearThreadLocals();
                            }
                        });
                        threads[i].start();
                    }

                    for (Thread thread : threads) {
                        thread.join();
                    }

                    Assert.assertEquals("Expected all concurrent exports with different codecs to succeed",
                            threadCount, successCount.get());
                });
    }

    @Test
    public void testEmptyTable() throws Exception {
        getExportTester()
                .run((engine, sqlExecutionContext) -> {
                    engine.execute("CREATE TABLE codec_zstd_test AS (SELECT x FROM long_sequence(5))", sqlExecutionContext);
                    params.clear();
                    params.put("fmt", "parquet");
                    params.put("query", "SELECT * FROM codec_zstd_test where 1 = 2");
                    // Validate the response is valid Parquet with expected metadata.
                    // Exact binary layout may differ between export paths.
                    testHttpClient.assertGetContains(
                            "/exp",
                            "{\"version\":1,\"schema\":[{\"column_type\":6,\"column_top\":0,\"id\":0}]}",
                            params
                    );
                });
    }

    @Test
    public void testExpCsvExportPivotProtectedColumnNames() throws Exception {
        getExportTester()
                .run((engine, sqlExecutionContext) -> {
                    engine.execute("CREATE TABLE data (grp INT, cat STRING, val INT)", sqlExecutionContext);
                    engine.execute("INSERT INTO data VALUES (1,'in',10),(1,'and',20),(2,'in',30),(2,'and',40)", sqlExecutionContext);

                    // Operator-token pivot columns are quote-protected internally; the CSV export
                    // must emit clean, ordinary CSV-quoted headers ("in","and"), not the protective
                    // quotes escaped into the name ("""in""","""and""") - a regression for the leak.
                    String expectedCsv = """
                            "grp","in","and"\r
                            1,10,20\r
                            2,30,40\r
                            """;

                    CharSequenceObjHashMap<String> params = new CharSequenceObjHashMap<>();
                    params.put("query", "data PIVOT (sum(val) FOR cat IN ('in','and') GROUP BY grp) ORDER BY grp");
                    params.put("format", "csv");
                    testHttpClient.assertGet("/exp", expectedCsv, params, null, null);
                });
    }

    @Test
    public void testExpCsvExportStillWorks() throws Exception {
        getExportTester()
                .run((engine, sqlExecutionContext) -> {
                    engine.execute("CREATE TABLE csv_export_test AS (" +
                            "SELECT x FROM long_sequence(3)" +
                            ")", sqlExecutionContext);

                    // Test CSV export (explicit format)
                    String expectedCsv = """
                            "x"\r
                            1\r
                            2\r
                            3\r
                            """;

                    CharSequenceObjHashMap<String> params = new CharSequenceObjHashMap<>();
                    params.put("query", "SELECT * FROM csv_export_test");
                    params.put("format", "csv");

                    testHttpClient.assertGet("/exp", expectedCsv, params, null, null);
                });
    }

    @Test
    public void testExpDefaultFormatIsCsv() throws Exception {
        getExportTester()
                .run((engine, sqlExecutionContext) -> {
                    // Create test table
                    engine.execute("CREATE TABLE default_format_test AS (" +
                            "SELECT x FROM long_sequence(2)" +
                            ")", sqlExecutionContext);

                    // Test without format parameter (should default to CSV)
                    String expectedCsv = """
                            "x"\r
                            1\r
                            2\r
                            """;

                    CharSequenceObjHashMap<String> params = new CharSequenceObjHashMap<>();
                    params.put("query", "SELECT * FROM default_format_test");
                    testHttpClient.assertGet("/exp", expectedCsv, params, null, null);
                });
    }

    @Test
    public void testExpExplainRecompilesAfterTableAlteredBeforeCursorOpen() throws Exception {
        // The older trigger of the same recompile: a table the explained query reads gains a
        // column after /exp compiled the statement and before it opened the cursor.
        getExportTester()
                .run((engine, sqlExecutionContext) -> {
                    engine.execute(
                            "CREATE TABLE explain_altered_t (ts TIMESTAMP, symbol SYMBOL, price DOUBLE) TIMESTAMP(ts) PARTITION BY DAY",
                            sqlExecutionContext
                    );
                    assertExpExplainRecompilesAfterConcurrentDdl(
                            engine,
                            sqlExecutionContext,
                            "EXPLAIN SELECT symbol, sum(price) AS total FROM explain_altered_t",
                            "ALTER TABLE explain_altered_t ADD COLUMN extra INT",
                            """
                                    "QUERY PLAN"\r
                                    "GroupBy vectorized: true workers: 1"\r
                                    "  keys: [symbol]"\r
                                    "  values: [sum(price)]"\r
                                    "    PageFrame"\r
                                    "        Row forward scan"\r
                                    "        Frame forward scan on: explain_altered_t"\r
                                    """
                    );
                });
    }

    @Test
    public void testExpExplainRecompilesAfterViewRedefinedBeforeCursorOpen() throws Exception {
        // EXPLAIN opens the cursor of the plan it prints, so a view redefined after /exp compiled
        // the statement and before it opened the cursor makes that plan stale. /exp has to
        // recompile the EXPLAIN, as it recompiles a SELECT, and answer with the new plan.
        getExportTester()
                .run((engine, sqlExecutionContext) -> {
                    engine.execute(
                            "CREATE TABLE explain_redefined_t (ts TIMESTAMP, symbol SYMBOL, price DOUBLE) TIMESTAMP(ts) PARTITION BY DAY",
                            sqlExecutionContext
                    );
                    engine.execute(
                            "CREATE VIEW explain_redefined_v AS (SELECT ts, symbol, price FROM explain_redefined_t)",
                            sqlExecutionContext
                    );
                    assertExpExplainRecompilesAfterConcurrentDdl(
                            engine,
                            sqlExecutionContext,
                            "EXPLAIN SELECT * FROM explain_redefined_v",
                            "ALTER VIEW explain_redefined_v AS (SELECT symbol, sum(price) AS total FROM explain_redefined_t)",
                            """
                                    "QUERY PLAN"\r
                                    "GroupBy vectorized: true workers: 1"\r
                                    "  keys: [symbol]"\r
                                    "  values: [sum(price)]"\r
                                    "    PageFrame"\r
                                    "        Row forward scan"\r
                                    "        Frame forward scan on: explain_redefined_t"\r
                                    """
                    );
                });
    }

    @Test
    public void testExpInvalidFormatReturnsError() throws Exception {
        getExportTester()
                .run((engine, sqlExecutionContext) -> {
                    engine.execute("CREATE TABLE invalid_format_test AS (" +
                            "SELECT x FROM long_sequence(2)" +
                            ")", sqlExecutionContext);

                    CharSequenceObjHashMap<String> params = new CharSequenceObjHashMap<>();
                    params.put("query", "select * from invalid_format_test");
                    params.put("fmt", "invalid");
                    testHttpClient.assertGet("/exp", "{\"query\":\"select * from invalid_format_test\",\"error\":\"unrecognised format [format=invalid]\",\"position\":0}", params, null, null);
                });
    }

    @Test
    public void testExpRejectsNonSelectForParquet() throws Exception {
        getExportTester()
                .run((engine, sqlExecutionContext) -> {
                    engine.execute("CREATE TABLE reject_non_select_test AS (SELECT x FROM long_sequence(2))", sqlExecutionContext);
                    testHttpClient.assertGetParquet("/exp", "{\"query\":\"INSERT INTO reject_non_select_test SELECT * FROM reject_non_select_test\",\"error\":\"/exp endpoint only accepts SELECT\",\"position\":0}", "INSERT INTO reject_non_select_test SELECT * FROM reject_non_select_test");
                });
    }

    @Test
    public void testExportDropConnection() throws Exception {
        assertMemoryLeak(() -> getExportTester()
                .runNoLeakCheck(null, (engine, _) -> {
                    HttpClient client = testHttpClient.getHttpClient();
                    HttpClient.Request req = client.newRequest("localhost", 9001);
                    req.GET().url("/exp").query("query", "generate_series(0, '9999-01-01', '1U');");
                    req.query("fmt", "parquet");
                    try (var ignore = req.send()) {
                        for (int i = 0; i < 50; i++) {
                            if (engine.getCopyExportContext().getActiveExportId() != -1) {
                                break;
                            }
                            Os.sleep(100);
                        }
                    }
                    client.disconnect();


                    int count = 100;
                    for (int i = 0; i < count; i++) {
                        if (engine.getCopyExportContext().getActiveExportId() == -1) {
                            break;
                        }
                        if (i == count - 1) {
                            Assert.fail("Failed to cancel export");
                        }
                        Os.sleep(100);
                    }
                }));
    }

    @Test
    public void testExportParquetFuzz() throws Exception {
        getExportTester()
                .run((HttpQueryTestBuilder.HttpClientCode) (engine, sqlExecutionContext) -> {
                            engine.execute("""
                                    create table xyz as (select
                                        rnd_int() a,
                                        rnd_double() b,
                                        timestamp_sequence(0,1000) ts
                                        from long_sequence(1000)
                                    ) timestamp(ts) partition by hour""");

                            String[] queries = new String[]{
                                    "select count() from xyz",
                                    "select a from xyz limit 1",
                                    "select b from xyz limit 5",
                                    "select ts, b from xyz limit 150",
                            };
                            assertParquetExportDataCorrectness(engine, sqlExecutionContext, queries, 100, 1191);
                        }
                );
    }

    @Test
    public void testExportWithAddColumn() throws Exception {
        getExportTester()
                .run((engine, _) -> {
                    engine.execute("create table test_table (ts TIMESTAMP, x int) timestamp(ts) partition by day wal;");
                    engine.execute("insert into test_table values ('2020-01-01T00:00:00.000000Z', 0), ('2020-01-02T00:00:00.000000Z', 1), ('2020-01-03T00:00:00.000000Z', 3)");
                    drainWalQueue(engine);
                    engine.execute("alter table test_table add column y int");
                    drainWalQueue(engine);
                    engine.execute("insert into test_table values ('2020-01-01T00:00:00.000001Z', 4, 100), ('2020-01-01T00:00:00.000002Z', 5, 101), ('2020-01-03T00:00:00.000000Z', 6, 102)");
                    drainWalQueue(engine);
                    params.clear();
                    params.put("fmt", "parquet");
                    testHttpClient.assertGetParquet("/exp", 1246, params, "test_table");
                });
    }

    @Test
    public void testExportWithNowFunc() throws Exception {
        getExportTester().withMicrosecondClock(() -> 3000000L)
                .run((engine, sqlExecutionContext) -> {
                    sqlExecutionContext.setNowAndFixClock(1000000L, ColumnType.TIMESTAMP_MICRO);
                    engine.execute("CREATE TABLE basic_parquet_test AS (" +
                            "SELECT x as id, 'test_' || x as name, x * 1.5 as value, timestamp_sequence(0, 1000000L) as ts " +
                            "FROM long_sequence(5)" +
                            ")", sqlExecutionContext);
                    testHttpClient.assertGetParquet("/exp", 1303, "select * from basic_parquet_test where ts < now()");
                });
    }

    @Test
    public void testExportWithProjection() throws Exception {
        getExportTester()
                .run((engine, _) -> {
                    engine.execute("create table test_table (ts TIMESTAMP, x int) timestamp(ts) partition by day wal;");
                    engine.execute("insert into test_table values ('2020-01-01T00:00:00.000000Z', 0), ('2020-01-02T00:00:00.000000Z', 1), ('2020-01-03T00:00:00.000000Z', 2)");
                    drainWalQueue(engine);
                    params.clear();
                    params.put("fmt", "parquet");
                    testHttpClient.assertGetParquet("/exp", 816, params, "select x, ts from test_table");
                });
    }

    @Test
    public void testExportWithTimestampDescending() throws Exception {
        getExportTester()
                .run((engine, _) -> {
                    engine.execute("create table test_table (ts TIMESTAMP, x int)");
                    engine.execute("insert into test_table values ('2020-01-01T00:00:00.000000Z', 0), ('2020-01-02T00:00:00.000000Z', 1), ('2020-01-03T00:00:00.000000Z', 2)");
                    drainWalQueue(engine);
                    params.clear();
                    params.put("fmt", "parquet");
                    testHttpClient.assertGetParquet("/exp", 655, params, "select * from test_table order by ts desc");
                    testHttpClient.assertGetParquet("/exp", 652, params, "select * from test_table order by ts desc limit 2");
                });
    }

    @Test
    public void testExportWithoutTimestamp() throws Exception {
        getExportTester()
                .run((engine, _) -> {
                    engine.execute("create table test_table (ts TIMESTAMP, x int)");
                    engine.execute("insert into test_table values ('2020-01-01T00:00:00.000000Z', 0), ('2020-01-02T00:00:00.000000Z', 1), ('2020-01-03T00:00:00.000000Z', 2)");
                    drainWalQueue(engine);
                    params.clear();
                    params.put("fmt", "parquet");
                    testHttpClient.assertGetParquet("/exp", 660, params, "test_table");
                });
    }

    @Test
    public void testJsonConnectionCounterDoesNotGoNegativeWithConcurrentExports() throws Exception {
        getExportTester()
                .run((engine, sqlExecutionContext) -> {
                    // Create a test table using the engine to ensure it's created successfully
                    engine.execute("CREATE TABLE test_json_conn_table AS (" +
                                    "SELECT x as id, 'test_' || x as name FROM long_sequence(100))",
                            sqlExecutionContext);

                    final int numExportThreads = 4;
                    final int numJsonThreads = 3;
                    final int requestsPerThread = 5;
                    final AtomicInteger errors = new AtomicInteger();
                    final ObjList<Thread> threads = new ObjList<>();
                    final CyclicBarrier expBarrier = new CyclicBarrier(numExportThreads);
                    final CyclicBarrier jsonBarrier = new CyclicBarrier(numJsonThreads);

                    // Start export threads
                    for (int i = 0; i < numExportThreads; i++) {
                        Thread thread = new Thread(() -> {
                            TestUtils.await(expBarrier);
                            try {
                                try (TestHttpClient client = new TestHttpClient()) {
                                    client.port = testHttpClient.port;
                                    client.setKeepConnection(true);
                                    CharSequenceObjHashMap<String> params = new CharSequenceObjHashMap<>();
                                    for (int n = 0; n < requestsPerThread; n++) {
                                        params.clear();
                                        params.put("fmt", "parquet");
                                        params.put("query", "test_json_conn_table");
                                        client.assertGetParquet("/exp", 1741, params, null);
                                    }
                                }
                            } catch (Throwable e) {
                                LOG.error().$(e.getMessage()).$();
                                errors.incrementAndGet();
                            } finally {
                                Path.clearThreadLocals();
                            }
                        });
                        threads.add(thread);
                    }

                    // Start JSON query threads
                    for (int i = 0; i < numJsonThreads; i++) {
                        Thread thread = new Thread(() -> {
                            TestUtils.await(jsonBarrier);
                            try {
                                try (final HttpClient client = HttpClientFactory.newPlainTextInstance(new DefaultHttpClientConfiguration())) {
                                    for (int n = 0; n < requestsPerThread; n++) {
                                        try (var respHeaders = client.newRequest("localhost", testHttpClient.port)
                                                .GET()
                                                .url("/exec")
                                                .query("query", "SELECT * FROM test_json_conn_table LIMIT 50")
                                                .send()) {
                                            respHeaders.await();
                                        }
                                    }
                                }
                            } catch (Throwable e) {
                                LOG.error().$(e.getMessage()).$();
                                errors.incrementAndGet();
                            }
                        });
                        threads.add(thread);
                    }

                    // Start all threads
                    for (int i = 0; i < threads.size(); i++) {
                        threads.getQuick(i).start();
                    }

                    // Wait for all threads to complete, then verify connection count returns to 0
                    try {
                        for (int i = 0; i < threads.size(); i++) {
                            threads.getQuick(i).join();
                        }
                    } finally {
                        threads.clear();
                    }

                    // All requests should have completed successfully
                    Assert.assertEquals("No errors should occur during concurrent export/json operations", 0, errors.get());
                });
    }

    @Test
    public void testOnParquetPartition() throws Exception {
        getExportTester()
                .run((engine, sqlExecutionContext) -> {
                    engine.execute("create table test_table (ts TIMESTAMP, x int, sym symbol) timestamp(ts) partition by day wal;");
                    engine.execute("insert into test_table " +
                            "select dateadd('d', ((x-1)/1000)::int, '2020-01-01T00:00:00.000000Z'::timestamp) + ((x-1) % 1000) * 1000000L, " +
                            "x::int, " +
                            "case when x % 2 = 0 then 'symA' else 'symB' end " +
                            "from long_sequence(10000)");
                    drainWalQueue(engine);
                    assertQuery("select day(ts), count(*) from test_table group by day(ts) order by day(ts)")
                            .withEngine(engine)
                            .withContext(sqlExecutionContext)
                            .noLeakCheck()
                            .returnsOnce("""
                                    day	count
                                    1	1000
                                    2	1000
                                    3	1000
                                    4	1000
                                    5	1000
                                    6	1000
                                    7	1000
                                    8	1000
                                    9	1000
                                    10	1000
                                    """);
                    engine.execute("alter table test_table convert partition to parquet where ts in '2020-01-01'");
                    engine.execute("alter table test_table convert partition to parquet where ts in '2020-01-03'");
                    engine.execute("alter table test_table convert partition to parquet where ts in '2020-01-05'");
                    engine.execute("alter table test_table convert partition to parquet where ts in '2020-01-07'");
                    engine.execute("alter table test_table convert partition to parquet where ts in '2020-01-10'");
                    drainWalQueue(engine);
                    params.clear();
                    params.put("fmt", "parquet");
                    testHttpClient.assertGetParquet("/exp", 42_073, params, "test_table");
                    params.put("row_group_size", "1000");
                    testHttpClient.assertGetParquet("/exp", 47_889, params, "test_table");
                    params.put("row_group_size", "500");
                    testHttpClient.assertGetParquet("/exp", 55_290, params, "test_table");
                    params.put("row_group_size", "999");
                    testHttpClient.assertGetParquet("/exp", 49_384, params, "test_table");
                    params.put("row_group_size", "201");
                    testHttpClient.assertGetParquet("/exp", 78_094, params, "test_table");
                    params.put("row_group_size", "2001");
                    testHttpClient.assertGetParquet("/exp", 45_037, params, "test_table");
                    params.put("row_group_size", "10000");
                    testHttpClient.assertGetParquet("/exp", 42_073, params, "test_table");
                    // Each round re-exports the full 10k-row table over the forced byte-level HTTP
                    // fragmentation from getExportTester(), slow on Mac/Windows. The assertGetParquet
                    // calls above already cover every row_group_size, so fewer rounds suffice.
                    assertParquetExportDataCorrectness(engine, sqlExecutionContext, new String[]{"test_table"}, Os.isLinux() ? 10 : 3, 10091);
                });
    }

    @Test
    public void testParquetExportBinaryColumnKeepsParquetEncodings() throws Exception {
        // A BINARY column in a select without page frames routes /exp through a temp table, which /exp encodes with
        // its streaming writer.
        getExportTester()
                .run((engine, sqlExecutionContext) -> {
                    engine.execute(
                            "CREATE TABLE bt (metric INT PARQUET(RLE_DICTIONARY), bin BINARY PARQUET(PLAIN), ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY",
                            sqlExecutionContext
                    );
                    engine.execute("""
                            INSERT INTO bt VALUES
                                (10, rnd_bin(2, 2, 0), '2024-01-01T00:00:00.000000Z'),
                                (10, rnd_bin(2, 2, 0), '2024-01-01T01:00:00.000000Z'),
                                (20, rnd_bin(2, 2, 0), '2024-01-02T00:00:00.000000Z'),
                                (NULL, NULL, '2024-01-02T01:00:00.000000Z')
                            """, sqlExecutionContext);
                    final String query = "SELECT * FROM bt WHERE metric > 0";
                    assertExportMode(engine, sqlExecutionContext, query, ParquetExportMode.TEMP_TABLE);
                    try (
                            TestHttpClient httpClient = new TestHttpClient();
                            var sink = new DirectUtf8Sink(16_384)
                    ) {
                        exportParquet(httpClient, sink, query);
                        assertParquetMatchesQuery(engine, sqlExecutionContext, sink, query, "binary_settings.parquet", "ts");
                    }
                    final String parquetPath = root + "/export/binary_settings.parquet";
                    final FilesFacade ff = engine.getConfiguration().getFilesFacade();
                    ParquetTestUtils.assertColumnsUseDictionaryEncoding(parquetPath, ff, 0);
                    // BINARY defaults to DELTA_LENGTH_BYTE_ARRAY
                    ParquetTestUtils.assertColumnsUseEncoding(parquetPath, ff, ParquetEncoding.ENCODING_PLAIN, 1);
                    ParquetTestUtils.assertColumnsDoNotUseEncoding(parquetPath, ff, ParquetEncoding.ENCODING_DELTA_LENGTH_BYTE_ARRAY, 1);
                });
    }

    @Test
    public void testParquetExportBloomFilterColumnsMultiple() throws Exception {
        getExportTester()
                .run((engine, sqlExecutionContext) -> {
                    engine.execute("CREATE TABLE bloom_multi_test AS (" +
                            "SELECT x AS id, 'name_' || x AS name, x * 1.5 AS value " +
                            "FROM long_sequence(10000)" +
                            ")", sqlExecutionContext);
                    params.clear();
                    params.put("fmt", "parquet");
                    testHttpClient.assertGetParquet("/exp", 128_377, params, "SELECT * FROM bloom_multi_test");
                    params.put("bloom_filter_columns", "id,name,value");
                    params.put("bloom_filter_fpp", "0.05");
                    testHttpClient.assertGetParquet("/exp", 177_628, params, "SELECT * FROM bloom_multi_test");
                });
    }

    @Test
    public void testParquetExportBloomFilterColumnsNonExistent() throws Exception {
        getExportTester()
                .run((engine, sqlExecutionContext) -> {
                    engine.execute("CREATE TABLE bloom_noexist_test AS (" +
                            "SELECT x AS id, 'name_' || x AS name " +
                            "FROM long_sequence(100)" +
                            ")", sqlExecutionContext);
                    params.clear();
                    params.put("query", "SELECT * FROM bloom_noexist_test");
                    params.put("fmt", "parquet");

                    params.put("bloom_filter_columns", "no_such_col");
                    String expectedError = "{\"query\":\"SELECT * FROM bloom_noexist_test\"," +
                            "\"error\":\"bloom_filter_columns contains non-existent column: no_such_col\"," +
                            "\"position\":0}";
                    testHttpClient.assertGet("/exp", expectedError, params, null, null);

                    params.put("bloom_filter_columns", "id,no_such_col,name");
                    testHttpClient.assertGet("/exp", expectedError, params, null, null);
                });
    }

    @Test
    public void testParquetExportBloomFilterColumnsSingle() throws Exception {
        getExportTester()
                .run((engine, sqlExecutionContext) -> {
                    engine.execute("CREATE TABLE bloom_single_test AS (" +
                            "SELECT x AS id, 'name_' || x AS name " +
                            "FROM long_sequence(10000)" +
                            ")", sqlExecutionContext);
                    params.clear();
                    params.put("fmt", "parquet");
                    testHttpClient.assertGetParquet("/exp", 81_769, params, "SELECT * FROM bloom_single_test");
                    params.put("bloom_filter_columns", "id");
                    testHttpClient.assertGetParquet("/exp", 98_186, params, "SELECT * FROM bloom_single_test");
                });
    }

    @Test
    public void testParquetExportBloomFilterColumnsWithSpaces() throws Exception {
        getExportTester()
                .run((engine, sqlExecutionContext) -> {
                    engine.execute("CREATE TABLE bloom_spaces_test AS (" +
                            "SELECT x AS id, 'name_' || x AS name, x * 1.5 AS value " +
                            "FROM long_sequence(1000)" +
                            ")", sqlExecutionContext);
                    params.clear();
                    params.put("fmt", "parquet");
                    params.put("bloom_filter_columns", " id , name , value ");
                    testHttpClient.assertGetParquet("/exp", 20_004, params, "bloom_spaces_test");
                    params.put("bloom_filter_columns", "id ,name,value");
                    testHttpClient.assertGetParquet("/exp", 20_004, params, "bloom_spaces_test");
                });
    }

    @Test
    public void testParquetExportBloomFilterFppBoundaryOne() throws Exception {
        getExportTester()
                .run((engine, sqlExecutionContext) -> {
                    engine.execute("CREATE TABLE bloom_fpp_one_test AS (SELECT x FROM long_sequence(5))", sqlExecutionContext);
                    params.clear();
                    params.put("query", "SELECT * FROM bloom_fpp_one_test");
                    params.put("fmt", "parquet");
                    params.put("bloom_filter_fpp", "1");

                    String expectedError = "{\"query\":\"SELECT * FROM bloom_fpp_one_test\",\"error\":\"bloom_filter_fpp must be between 0 and 1 (exclusive): 1\",\"position\":0}";
                    testHttpClient.assertGet("/exp", expectedError, params, null, null);
                });
    }

    @Test
    public void testParquetExportBloomFilterFppBoundaryZero() throws Exception {
        getExportTester()
                .run((engine, sqlExecutionContext) -> {
                    engine.execute("CREATE TABLE bloom_fpp_zero_test AS (SELECT x FROM long_sequence(5))", sqlExecutionContext);
                    params.clear();
                    params.put("query", "SELECT * FROM bloom_fpp_zero_test");
                    params.put("fmt", "parquet");
                    params.put("bloom_filter_fpp", "0");

                    String expectedError = "{\"query\":\"SELECT * FROM bloom_fpp_zero_test\",\"error\":\"bloom_filter_fpp must be between 0 and 1 (exclusive): 0\",\"position\":0}";
                    testHttpClient.assertGet("/exp", expectedError, params, null, null);
                });
    }

    @Test
    public void testParquetExportBloomFilterFppGreaterThanOne() throws Exception {
        getExportTester()
                .run((engine, sqlExecutionContext) -> {
                    engine.execute("CREATE TABLE bloom_fpp_gt1_test AS (SELECT x FROM long_sequence(5))", sqlExecutionContext);
                    params.clear();
                    params.put("query", "SELECT * FROM bloom_fpp_gt1_test");
                    params.put("fmt", "parquet");
                    params.put("bloom_filter_fpp", "1.5");

                    String expectedError = "{\"query\":\"SELECT * FROM bloom_fpp_gt1_test\",\"error\":\"bloom_filter_fpp must be between 0 and 1 (exclusive): 1.5\",\"position\":0}";
                    testHttpClient.assertGet("/exp", expectedError, params, null, null);
                });
    }

    @Test
    public void testParquetExportBloomFilterFppInvalidValue() throws Exception {
        getExportTester()
                .run((engine, sqlExecutionContext) -> {
                    engine.execute("CREATE TABLE bloom_fpp_invalid_test AS (SELECT x FROM long_sequence(5))", sqlExecutionContext);
                    params.clear();
                    params.put("query", "SELECT * FROM bloom_fpp_invalid_test");
                    params.put("fmt", "parquet");
                    params.put("bloom_filter_fpp", "not_a_number");

                    String expectedError = "{\"query\":\"SELECT * FROM bloom_fpp_invalid_test\",\"error\":\"invalid bloom_filter_fpp value: not_a_number\",\"position\":0}";
                    testHttpClient.assertGet("/exp", expectedError, params, null, null);
                });
    }

    @Test
    public void testParquetExportBloomFilterFppNegative() throws Exception {
        getExportTester()
                .run((engine, sqlExecutionContext) -> {
                    engine.execute("CREATE TABLE bloom_fpp_neg_test AS (SELECT x FROM long_sequence(5))", sqlExecutionContext);
                    params.clear();
                    params.put("query", "SELECT * FROM bloom_fpp_neg_test");
                    params.put("fmt", "parquet");
                    params.put("bloom_filter_fpp", "-0.5");

                    String expectedError = "{\"query\":\"SELECT * FROM bloom_fpp_neg_test\",\"error\":\"bloom_filter_fpp must be between 0 and 1 (exclusive): -0.5\",\"position\":0}";
                    testHttpClient.assertGet("/exp", expectedError, params, null, null);
                });
    }

    @Test
    public void testParquetExportBloomFilterFppValid() throws Exception {
        getExportTester()
                .run((engine, sqlExecutionContext) -> {
                    engine.execute("CREATE TABLE bloom_fpp_valid_test AS (" +
                            "SELECT x AS id FROM long_sequence(10000)" +
                            ")", sqlExecutionContext);
                    params.clear();
                    params.put("fmt", "parquet");
                    params.put("bloom_filter_columns", "id");
                    params.put("bloom_filter_fpp", "0.01");
                    testHttpClient.assertGetParquet("/exp", 56_834, params, "SELECT * FROM bloom_fpp_valid_test");

                    params.put("bloom_filter_fpp", "0.1");
                    testHttpClient.assertGetParquet("/exp", 48_642, params, "SELECT * FROM bloom_fpp_valid_test");

                    params.put("bloom_filter_fpp", "0.99");
                    testHttpClient.assertGetParquet("/exp", 42_495, params, "SELECT * FROM bloom_fpp_valid_test");
                });
    }

    @Test
    public void testParquetExportCancel() throws Exception {
        getExportTester()
                .run((engine, sqlExecutionContext) -> {
                    params.clear();
                    params.put("query", "generate_series(0, '9999-01-01', '1U')");
                    params.put("fmt", "parquet");
                    params.put("compression_codec", "gzip");
                    params.put("row_group_size", "500");

                    FutureTask<Void> cancel = startCancelThread(engine, sqlExecutionContext);
                    // With direct export (no temp table), data may start streaming before
                    // the cancel arrives, causing the server to disconnect.
                    try {
                        testHttpClient.assertGetContains("/exp", "cancelled by user", params);
                    } catch (HttpClientException e) {
                        String msg = e.getMessage();
                        Assert.assertTrue(
                                "unexpected error: " + msg,
                                msg.contains("peer disconnect") || msg.contains("malformed chunk")
                        );
                    }
                    cancel.get();
                });
    }

    @Test
    public void testParquetExportCancelNodelay() throws Exception {
        getExportTester()
                .run((engine, sqlExecutionContext) -> {
                    params.clear();
                    params.put("query", "generate_series(0, '9999-01-01', '1U')");
                    params.put("fmt", "parquet");
                    params.put("compression_codec", "gzip");
                    params.put("row_group_size", "500");
                    params.put("rmode", "nodelay");

                    FutureTask<Void> cancel = startCancelThread(engine, sqlExecutionContext);
                    String expectedError = "cancelled by user";
                    try {
                        testHttpClient.assertGetContains("/exp", expectedError, params);
                        Assert.fail("server should disconnect");
                    } catch (HttpClientException e) {
                        // Cancel during streaming can cause either a clean disconnect
                        // or a malformed chunk (if data was already partially sent)
                        String msg = e.getMessage();
                        Assert.assertTrue(
                                "expected 'peer disconnect' or 'malformed chunk' but got: " + msg,
                                msg.contains("peer disconnect") || msg.contains("malformed chunk")
                        );
                    }
                    cancel.get();
                });
    }

    @Test
    public void testParquetExportChunkedSending() throws Exception {
        getExportTester()
                .run((engine, sqlExecutionContext) -> {
                    // Create test table with various data types
                    engine.execute("CREATE TABLE chunked_parquet_test AS (" +
                            "SELECT " +
                            "x::int as int_col, " +
                            "x::long as long_col, " +
                            "x * 1.5 as double_col, " +
                            "(x % 2) = 0 as bool_col, " +
                            "'chunk_data_' || x as str_col, " +
                            "timestamp_sequence(0, 50000L) as ts_col " +
                            "FROM long_sequence(100)" +
                            ")", sqlExecutionContext);

                    CharSequenceObjHashMap<String> params = new CharSequenceObjHashMap<>();
                    params.put("query", "select * from chunked_parquet_test");
                    params.put("fmt", "parquet");
                    params.put("filename", "chunked_test");

                    // Test that chunked parquet export request is properly handled
                    testHttpClient.assertGet("/exp", "PAR1\u0015\u0000\u0015", params, null, null);
                });
    }

    @Test
    public void testParquetExportClearsTaskBeforeTrackerCursor() throws Exception {
        assertParquetExportTaskClosesBeforeTrackerCursor(false);
    }

    @Test
    public void testParquetExportClosesTaskBeforeTrackerCursor() throws Exception {
        assertParquetExportTaskClosesBeforeTrackerCursor(true);
    }

    @Test
    public void testParquetExportCompressionCode() throws Exception {
        getExportTester()
                .run((engine, sqlExecutionContext) -> {
                    engine.execute("CREATE TABLE codec_zstd_test AS (SELECT x FROM long_sequence(5))", sqlExecutionContext);
                    params.clear();
                    params.put("fmt", "parquet");
                    params.put("query", "SELECT * FROM codec_zstd_test");

                    params.put("compression_codec", "lz4_raw");
                    testHttpClient.assertGet(
                            "/exp",
                            "PAR1\u0015\u0000\u0015\\\u0015N,\u0015\n" +
                                    "\u0015\u0000\u0015\u0006\u0015\u0006\u001C6\u0000(\b\u0005\u0000\u0000\u0000\u0000\u0000\u0000\u0000\u0018\b\u0001\u0000\u0000\u0000\u0000\u0000\u0000\u0000\u0000\u0000\u0000",
                            params,
                            null,
                            null
                    );

                    params.put("compression_codec", "lzo");
                    testHttpClient.assertGet(
                            "/exp",
                            "{\"query\":\"SELECT * FROM codec_zstd_test\"," +
                                    "\"error\":\"invalid compression codec[lzo], expected one of: uncompressed, snappy, gzip, brotli, zstd, lz4_raw\"," +
                                    "\"position\":0}",
                            params,
                            null,
                            null
                    );

                    params.put("compression_codec", "lz4");
                    testHttpClient.assertGet(
                            "/exp",
                            "{\"query\":\"SELECT * FROM codec_zstd_test\"," +
                                    "\"error\":\"invalid compression codec[lz4], expected one of: uncompressed, snappy, gzip, brotli, zstd, lz4_raw\"," +
                                    "\"position\":0}",
                            params,
                            null,
                            null
                    );

                    params.put("compression_codec", "brotli");
                    params.put("compression_level", "9");
                    testHttpClient.assertGet(
                            "/exp",
                            "PAR1\u0015\u0000\u0015\\\u0015.,\u0015\n" +
                                    "\u0015\u0000\u0015\u0006\u0015\u0006\u001C6\u0000(\b\u0005\u0000\u0000\u0000\u0000\u0000\u0000\u0000\u0018\b\u0001\u0000\u0000\u0000\u0000\u0000\u0000\u0000\u0000\u0000\u0000",
                            params,
                            null,
                            null
                    );

                    // Check nodealy when client sends PAR first produces exactly same output
                    params.put("rmode", "nodelay");
                    params.put("compression_codec", "brotli");
                    testHttpClient.assertGet(
                            "/exp",
                            "PAR1\u0015\u0000\u0015\\\u0015.,\u0015\n" +
                                    "\u0015\u0000\u0015\u0006\u0015\u0006\u001C6\u0000(\b\u0005\u0000\u0000\u0000\u0000\u0000\u0000\u0000\u0018\b\u0001\u0000\u0000\u0000\u0000\u0000\u0000\u0000\u0000\u0000\u0000",
                            params,
                            null,
                            null
                    );

                    params.put("compression_codec", "lz4_raw");
                    testHttpClient.assertGet(
                            "/exp",
                            "PAR1\u0015\u0000\u0015\\\u0015N,\u0015\n" +
                                    "\u0015\u0000\u0015\u0006\u0015\u0006\u001C6\u0000(\b\u0005\u0000\u0000\u0000\u0000\u0000\u0000\u0000\u0018\b\u0001\u0000\u0000\u0000\u0000\u0000\u0000\u0000\u0000\u0000\u0000",
                            params,
                            null,
                            null
                    );

                    params.put("parquet_version", "2");
                    params.put("compression_codec", "brotli");
                    testHttpClient.assertGet(
                            "/exp",
                            "PAR1\u0015\u0006\u0015T\u0015*\\\u0015\n\u0015\u0000\u0015\n\u0015\u0000\u0015\u0004\u0015\u0000\u0011\u001c6\u0000(\b\u0005\u0000\u0000\u0000\u0000\u0000\u0000\u0000\u0018\b\u0001\u0000\u0000\u0000\u0000\u0000\u0000\u0000\u0000\u0000\u0000\n\u0001",
                            params,
                            null,
                            null
                    );
                });
    }

    @Test
    public void testParquetExportCompressionCodecGzip() throws Exception {
        getExportTester()
                .run((engine, sqlExecutionContext) -> {
                    engine.execute("CREATE TABLE codec_gzip_test AS (SELECT x FROM long_sequence(5))", sqlExecutionContext);
                    params.clear();
                    params.put("query", "SELECT * FROM codec_gzip_test");
                    params.put("fmt", "parquet");
                    params.put("compression_codec", "gzip");
                    params.put("compression_level", "0");
                    testHttpClient.assertGet("/exp", "PAR1\u0015\u0000\u0015\\\u0015", params, null, null);
                });
    }

    @Test
    public void testParquetExportCompressionCodecSnappy() throws Exception {
        getExportTester()
                .run((engine, sqlExecutionContext) -> {
                    engine.execute("CREATE TABLE codec_snappy_test AS (SELECT x FROM long_sequence(5))", sqlExecutionContext);
                    params.clear();
                    params.put("fmt", "parquet");
                    params.put("compression_codec", "snappy");
                    testHttpClient.assertGetParquet("/exp", 405, params, "SELECT * FROM codec_snappy_test");
                });
    }

    @Test
    public void testParquetExportCompressionCodecUncompressed() throws Exception {
        getExportTester()
                .run((engine, sqlExecutionContext) -> {
                    engine.execute("CREATE TABLE codec_uncompressed_test AS (SELECT x FROM long_sequence(5))", sqlExecutionContext);
                    params.clear();
                    params.put("query", "SELECT * FROM codec_uncompressed_test");
                    params.put("fmt", "parquet");
                    params.put("compression_codec", "uncompressed");
                    testHttpClient.assertGetParquet("/exp", 411, params, "SELECT * FROM codec_uncompressed_test");
                });
    }

    @Test
    public void testParquetExportCompressionCodecZstd() throws Exception {
        getExportTester()
                .run((engine, sqlExecutionContext) -> {
                    engine.execute("CREATE TABLE codec_zstd_test AS (SELECT x FROM long_sequence(5))", sqlExecutionContext);
                    params.clear();
                    params.put("fmt", "parquet");
                    params.put("compression_codec", "zstd");
                    params.put("compression_level", "9");
                    testHttpClient.assertGetParquet("/exp", 410, params, "SELECT * FROM codec_zstd_test");
                });
    }

    @Test
    public void testParquetExportCompressionLevelInvalid() throws Exception {
        getExportTester()
                .run((engine, sqlExecutionContext) -> {
                    engine.execute("CREATE TABLE level_invalid_test AS (SELECT x FROM long_sequence(5))", sqlExecutionContext);
                    params.clear();
                    params.put("query", "SELECT * FROM level_invalid_test");
                    params.put("fmt", "parquet");
                    params.put("compression_level", "not_a_number");

                    String expectedError = "{\"query\":\"SELECT * FROM level_invalid_test\",\"error\":\"invalid compression level:not_a_number\",\"position\":0}";
                    testHttpClient.assertGet("/exp", expectedError, params, null, null);
                });
    }

    @Test
    public void testParquetExportCompressionLevelValid() throws Exception {
        getExportTester()
                .run((engine, sqlExecutionContext) -> {
                    engine.execute("CREATE TABLE level_valid_test AS (SELECT x FROM long_sequence(5))", sqlExecutionContext);

                    params.clear();
                    params.put("fmt", "parquet");
                    params.put("compression_codec", "gzip");
                    params.put("compression_level", "3");
                    testHttpClient.assertGetParquet("/exp", 405, params, "SELECT * FROM level_valid_test");

                    params.put("compression_codec", "zstd");
                    params.put("compression_level", "5");
                    testHttpClient.assertGetParquet("/exp", 410, params, "SELECT * FROM level_valid_test");

                    params.put("compression_codec", "zstd");
                    params.put("compression_level", "15");
                    testHttpClient.assertGetParquet("/exp", 404, params, "SELECT * FROM level_valid_test");
                });
    }

    @Test
    public void testParquetExportCursorBasedMultipleRowGroups() throws Exception {
        getExportTester()
                .run((engine, sqlExecutionContext) -> {
                    // CROSS JOIN produces a CURSOR_BASED factory (no page frame support).
                    // 10 x 500 = 5000 rows with computed columns and small row groups
                    // exercises the buffer pinning fix in the cursor-based path.
                    engine.execute("""
                            CREATE TABLE cb_t1 AS (
                                SELECT x AS a FROM long_sequence(10)
                            )""", sqlExecutionContext);
                    engine.execute("""
                            CREATE TABLE cb_t2 AS (
                                SELECT x AS b,
                                rnd_str(5, 10, 0) AS s,
                                rnd_varchar(5, 10, 0) AS vc,
                                rnd_double_array(1, 5) AS arr
                                FROM long_sequence(500)
                            )""", sqlExecutionContext);

                    String[] queries = {
                            "SELECT cb_t1.a + cb_t2.b AS sum_ab, cb_t2.s FROM cb_t1 CROSS JOIN cb_t2",
                            "SELECT cb_t1.a * cb_t2.b AS product, cb_t2.s FROM cb_t1 CROSS JOIN cb_t2",
                            // VARCHAR and ARRAY through cursor-based buffers
                            "SELECT cb_t1.a + cb_t2.b AS sum_ab, cb_t2.vc FROM cb_t1 CROSS JOIN cb_t2",
                            "SELECT cb_t1.a + cb_t2.b AS sum_ab, cb_t2.arr FROM cb_t1 CROSS JOIN cb_t2",
                    };

                    assertParquetExportDataCorrectness(engine, sqlExecutionContext, queries, queries.length * 3, 200);
                });
    }

    @Test
    public void testParquetExportCursorBasedKeepsSymbol() throws Exception {
        // CURSOR_BASED exports of shapes that pass a table's symbol keys through, on one keep-alive connection with random
        // send buffers and row group sizes: every file holds the query's rows and keeps the SYMBOL columns. The first
        // three exports reuse the export state for a SYMBOL at column 0, an INT at column 0 and a SYMBOL at column 2,
        // and no SYMBOL.
        getExportTester()
                .run((engine, sqlExecutionContext) -> {
                    createSymbolTables(engine, sqlExecutionContext);
                    final String[] queries = {
                            "SELECT h.sym, h.v FROM hsym h CROSS JOIN long_sequence(1)",
                            "SELECT h.v, h.ts, h.k FROM hsym h CROSS JOIN long_sequence(1)",
                            "SELECT h.v, h.ts FROM hsym h CROSS JOIN long_sequence(1)",
                            "SELECT sym, k, count() c FROM hsym ORDER BY sym, k",
                            "SELECT h.sym, d.sym dsym, d.w FROM hsym h LEFT JOIN hdim d ON h.sym = d.sym",
                            "SELECT * FROM hsym ORDER BY v DESC"
                    };
                    final int[][] keptColumns = {{0}, {2}, {}, {0, 1}, {0, 1}, {0, 1}};
                    // the designated timestamp of each file: the sorts by other columns drop it
                    final String[] timestamps = {null, "ts", "ts", null, null, null};
                    for (String query : queries) {
                        assertExportMode(engine, sqlExecutionContext, query, ParquetExportMode.CURSOR_BASED);
                    }
                    final FilesFacade ff = engine.getConfiguration().getFilesFacade();
                    try (
                            TestHttpClient httpClient = new TestHttpClient();
                            DirectUtf8Sink sink = new DirectUtf8Sink(16_384)
                    ) {
                        httpClient.setKeepConnection(true);
                        for (int i = 0; i < 3 * queries.length; i++) {
                            final int index = i < queries.length ? i : rnd.nextInt(queries.length);
                            final HttpClient.Request req = httpClient.getHttpClient().newRequest("localhost", 9001);
                            req.GET().url("/exp");
                            req.query("query", queries[index]);
                            req.query("fmt", "parquet");
                            req.query("row_group_size", String.valueOf(1 + rnd.nextInt(300)));
                            sink.clear();
                            httpClient.reqToSink(req, sink, null, null, null, null);
                            final String fileName = "cursor_symbol_" + i + ".parquet";
                            assertParquetMatchesQuery(engine, sqlExecutionContext, sink, queries[index], fileName, timestamps[index]);
                            if (keptColumns[index].length > 0) {
                                ParquetTestUtils.assertColumnTypes(root + "/export/" + fileName, ff, ColumnType.SYMBOL, keptColumns[index]);
                            }
                        }
                    }
                });
    }

    @Test
    public void testParquetExportCursorBasedSymbolAfterDroppedConnection() throws Exception {
        // A client drops the connection while the export of a kept SYMBOL column streams, and the next export of the
        // column runs.
        assertMemoryLeak(() -> getExportTester()
                .runNoLeakCheck(null, (engine, sqlExecutionContext) -> {
                    createSymbolTables(engine, sqlExecutionContext);
                    final HttpClient client = testHttpClient.getHttpClient();
                    final HttpClient.Request req = client.newRequest("localhost", 9001);
                    req.GET().url("/exp").query("query", "SELECT h.sym, x.x FROM hsym h CROSS JOIN long_sequence(1_000_000_000) x");
                    req.query("fmt", "parquet");
                    req.query("row_group_size", "500");
                    try (var ignore = req.send()) {
                        ParquetTestUtils.awaitExportStreamedRows(engine);
                    }
                    client.disconnect();
                    ParquetTestUtils.awaitExportsDrained(engine);

                    final String query = "SELECT h.sym, h.k, h.v FROM hsym h CROSS JOIN long_sequence(1)";
                    try (
                            TestHttpClient httpClient = new TestHttpClient();
                            DirectUtf8Sink sink = new DirectUtf8Sink(16_384)
                    ) {
                        exportParquet(httpClient, sink, query);
                        assertParquetMatchesQuery(engine, sqlExecutionContext, sink, query, "after_drop.parquet", null);
                        ParquetTestUtils.assertColumnTypes(root + "/export/after_drop.parquet", engine.getConfiguration().getFilesFacade(), ColumnType.SYMBOL, 0, 1);
                    }
                }));
    }

    @Test
    public void testParquetExportCursorBasedSymbolAfterTruncateAndInsert() throws Exception {
        // The same /exp query exports a kept SYMBOL column again after TRUNCATE empties its table, and after inserts
        // bring new symbols.
        getExportTester()
                .run((engine, sqlExecutionContext) -> {
                    engine.execute("CREATE TABLE tsym (sym SYMBOL, v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY", sqlExecutionContext);
                    engine.execute("INSERT INTO tsym VALUES ('a', 1, '2024-01-01T00:00:00.000000Z'), ('b', 2, '2024-01-01T01:00:00.000000Z')", sqlExecutionContext);
                    final String query = "SELECT t.sym, t.v FROM tsym t CROSS JOIN long_sequence(1)";
                    final FilesFacade ff = engine.getConfiguration().getFilesFacade();
                    try (
                            TestHttpClient httpClient = new TestHttpClient();
                            DirectUtf8Sink sink = new DirectUtf8Sink(16_384)
                    ) {
                        httpClient.setKeepConnection(true);
                        exportParquet(httpClient, sink, query);
                        assertParquetMatchesQuery(engine, sqlExecutionContext, sink, query, "before_truncate.parquet", null);
                        assertReadParquet(engine, sqlExecutionContext, "before_truncate.parquet", "sym\tv\na\t1\nb\t2\n");
                        ParquetTestUtils.assertColumnTypes(root + "/export/before_truncate.parquet", ff, ColumnType.SYMBOL, 0);

                        engine.execute("TRUNCATE TABLE tsym", sqlExecutionContext);
                        exportParquet(httpClient, sink, query);
                        assertParquetMatchesQuery(engine, sqlExecutionContext, sink, query, "after_truncate.parquet", null);
                        assertReadParquet(engine, sqlExecutionContext, "after_truncate.parquet", "sym\tv\n");
                        ParquetTestUtils.assertColumnTypes(root + "/export/after_truncate.parquet", ff, ColumnType.SYMBOL, 0);

                        engine.execute("INSERT INTO tsym VALUES ('c', 3, '2024-01-02T00:00:00.000000Z'), ('a', 4, '2024-01-02T01:00:00.000000Z')", sqlExecutionContext);
                        exportParquet(httpClient, sink, query);
                        assertParquetMatchesQuery(engine, sqlExecutionContext, sink, query, "after_insert.parquet", null);
                        assertReadParquet(engine, sqlExecutionContext, "after_insert.parquet", "sym\tv\nc\t3\na\t4\n");
                        ParquetTestUtils.assertColumnTypes(root + "/export/after_insert.parquet", ff, ColumnType.SYMBOL, 0);
                    }
                });
    }

    @Test
    public void testParquetExportDataPageSizeInvalid() throws Exception {
        getExportTester()
                .run((engine, sqlExecutionContext) -> {
                    engine.execute("CREATE TABLE page_size_invalid_test AS (SELECT x FROM long_sequence(5))", sqlExecutionContext);

                    params.clear();
                    params.put("query", "SELECT * FROM page_size_invalid_test");
                    params.put("fmt", "parquet");
                    params.put("data_page_size", "not_a_number");

                    String expectedError = "{\"query\":\"SELECT * FROM page_size_invalid_test\",\"error\":\"invalid data page size:not_a_number\",\"position\":0}";
                    testHttpClient.assertGet("/exp", expectedError, params, null, null);
                });
    }

    @Test
    public void testParquetExportDataPageSizeValid() throws Exception {
        getExportTester()
                .run((engine, sqlExecutionContext) -> {
                    engine.execute("CREATE TABLE page_size_valid_test AS (SELECT x FROM long_sequence(5000))", sqlExecutionContext);
                    params.clear();
                    params.put("fmt", "parquet");
                    params.put("data_page_size", "1024");
                    testHttpClient.assertGetParquet("/exp", 24_175, params, "SELECT * FROM page_size_valid_test");
                    params.put("data_page_size", "2048");
                    testHttpClient.assertGetParquet("/exp", 22_724, params, "SELECT * FROM page_size_valid_test");
                });
    }

    @Test
    public void testParquetExportDescendingPreservesDictionaryEncoding() throws Exception {
        getExportTester()
                .run((engine, sqlExecutionContext) -> {
                    engine.execute("""
                            CREATE TABLE desc_dict_test (
                                metric INT PARQUET(RLE_DICTIONARY),
                                total LONG PARQUET(RLE_DICTIONARY),
                                ts TIMESTAMP
                            ) TIMESTAMP(ts) PARTITION BY DAY
                            """, sqlExecutionContext);
                    engine.execute("""
                            INSERT INTO desc_dict_test VALUES
                                (10, 1000, '2020-01-01T00:00:00.000000Z'),
                                (20, 2000, '2020-01-01T01:00:00.000000Z'),
                                (10, 1000, '2020-01-02T00:00:00.000000Z'),
                                (30, 3000, '2020-01-02T01:00:00.000000Z'),
                                (20, 2000, '2020-01-03T00:00:00.000000Z'),
                                (40, 4000, '2020-01-03T01:00:00.000000Z')
                            """, sqlExecutionContext);

                    final String query =
                            "SELECT metric, total, ts, metric + 1 AS computed_metric FROM desc_dict_test ORDER BY ts DESC";
                    final String filename = "desc_dict_test.parquet";

                    try (TestHttpClient testHttpClient = new TestHttpClient();
                         var sink = new DirectUtf8Sink(16_384)
                    ) {
                        testHttpClient.setKeepConnection(true);
                        HttpClient.Request req = testHttpClient.getHttpClient().newRequest("localhost", 9001);
                        req.GET().url("/exp");
                        req.query("query", query);
                        req.query("fmt", "parquet");
                        req.query("rmode", "nodelay");
                        testHttpClient.reqToSink(req, sink, null, null, null, null);

                        assertParquetMatchesQuery(engine, sqlExecutionContext, sink, query, filename, null);
                        ParquetTestUtils.assertColumnsUseDictionaryEncoding(
                                root + "/export/" + filename,
                                engine.getConfiguration().getFilesFacade(),
                                0,
                                1
                        );
                        ParquetTestUtils.assertColumnsDoNotUseDictionaryEncoding(
                                root + "/export/" + filename,
                                engine.getConfiguration().getFilesFacade(),
                                3
                        );
                    }
                });
    }

    @Test
    public void testParquetExportDisabledReadOnlyInstance() throws Exception {
        Rnd rnd = TestUtils.generateRandom(LOG);
        TestUtils.assertMemoryLeak(() -> {
            int fragmentation = 300 + rnd.nextInt(100);
            LOG.info().$("=== fragmentation=").$(fragmentation).$();
            try (final TestServerMain serverMain = startWithEnvVariables(
                    DEBUG_FORCE_RECV_FRAGMENTATION_CHUNK_SIZE.getEnvVarName(), String.valueOf(fragmentation),
                    PropertyKey.HTTP_BIND_TO.getEnvVarName(), "0.0.0.0:0",
                    PropertyKey.LINE_TCP_ENABLED.getEnvVarName(), "false",
                    PropertyKey.PG_ENABLED.getEnvVarName(), "false",
                    PropertyKey.QUERY_TRACING_ENABLED.getEnvVarName(), "false"
            )) {
                serverMain.execute("CREATE TABLE basic_parquet_test AS (" +
                        "SELECT x as id, 'test_' || x as name, x * 1.5 as value, timestamp_sequence(0, 1000000L) as ts " +
                        "FROM long_sequence(5)" +
                        ")");
            }

            try (final TestServerMain serverMain = startWithEnvVariables(
                    DEBUG_FORCE_RECV_FRAGMENTATION_CHUNK_SIZE.getEnvVarName(), String.valueOf(fragmentation),
                    PropertyKey.HTTP_BIND_TO.getEnvVarName(), "0.0.0.0:0",
                    PropertyKey.LINE_TCP_ENABLED.getEnvVarName(), "false",
                    PropertyKey.PG_ENABLED.getEnvVarName(), "false",
                    PropertyKey.READ_ONLY_INSTANCE.getEnvVarName(), "true",
                    PropertyKey.QUERY_TRACING_ENABLED.getEnvVarName(), "false"
            )) {
                try (HttpClient httpClient = HttpClientFactory.newPlainTextInstance(new DefaultHttpClientConfiguration())) {
                    HttpClient.Request request = httpClient.newRequest("localhost", serverMain.getHttpServerPort());
                    request.GET()
                            .url("/exp")
                            .query("fmt", "parquet")
                            .query("query", "basic_parquet_test");

                    try (var headers = request.send()) {
                        headers.await();
                        TestUtils.assertEquals("400", headers.getStatusCode());
                    }
                }

                // Check no regression, table cannot be created on read-only instance
                try {
                    serverMain.execute("create table test (x int)");
                    Assert.fail("read only should fail creating a table");
                } catch (AssertionError ex) {
                    TestUtils.assertContains(ex.getMessage(), "Could not create table, instance is read only");
                }
            }
        });
    }

    @Test
    public void testParquetExportGivesRepeatedColumnDistinctFieldId() throws Exception {
        // A column that repeats a table column an earlier one exports takes its position as its Parquet field id, or the
        // lowest free id when another column holds that, so the export of its page frames succeeds and the other columns
        // keep their table's ids.
        getExportTesterPageFrame()
                .run((engine, sqlExecutionContext) -> {
                    engine.execute("CREATE TABLE rc (a INT, b SYMBOL, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY", sqlExecutionContext);
                    engine.execute("""
                            INSERT INTO rc VALUES
                                (1, 'x', '2024-01-01T00:00:00.000000Z'),
                                (NULL, NULL, '2024-01-01T01:00:00.000000Z')
                            """, sqlExecutionContext);
                    final String query = "SELECT b, b b2, a, ts FROM rc";
                    assertExportMode(engine, sqlExecutionContext, query, ParquetExportMode.DIRECT_PAGE_FRAME);
                    try (
                            TestHttpClient httpClient = new TestHttpClient();
                            var sink = new DirectUtf8Sink(16_384)
                    ) {
                        exportParquet(httpClient, sink, query);
                        assertParquetMatchesQuery(engine, sqlExecutionContext, sink, query, "repeated_column.parquet", "ts");
                    }
                    ParquetTestUtils.assertColumnIds(root + "/export/repeated_column.parquet", engine.getConfiguration().getFilesFacade(), "1,3,0,2");
                });
    }

    @Test
    public void testParquetExportInvalidCompressionCodec() throws Exception {
        getExportTester()
                .run((engine, sqlExecutionContext) -> {
                    engine.execute("CREATE TABLE codec_invalid_test AS (SELECT x FROM long_sequence(5))", sqlExecutionContext);

                    params.clear();
                    params.put("query", "SELECT * FROM codec_invalid_test");
                    params.put("fmt", "parquet");
                    params.put("compression_codec", "invalid_codec");
                    String expectedError = "{\"query\":\"SELECT * FROM codec_invalid_test\",\"error\":\"invalid compression codec[invalid_codec], expected one of: uncompressed, snappy, gzip, brotli, zstd, lz4_raw\",\"position\":0}";
                    testHttpClient.assertGet("/exp", expectedError, params, null, null);
                });
    }

    @Test
    public void testParquetExportInvalidCompressionLevel() throws Exception {
        getExportTester()
                .run((engine, sqlExecutionContext) -> {
                    engine.execute("CREATE TABLE level_invalid_test AS (SELECT x FROM long_sequence(5))", sqlExecutionContext);

                    params.clear();
                    params.put("query", "SELECT * FROM level_invalid_test");
                    params.put("fmt", "parquet");
                    params.put("compression_codec", "gzip");
                    params.put("compression_level", "-1");
                    String expectedError = "{\"query\":\"SELECT * FROM level_invalid_test\",\"error\":\"GZIP compression level must be between 0 and 9\",\"position\":0}";
                    testHttpClient.assertGet("/exp", expectedError, params, null, null);
                });
    }

    @Test
    public void testParquetExportLargeDataset() throws Exception {
        getExportTester()
                .run((engine, sqlExecutionContext) -> {
                    // Create a larger table to test export handling with substantial data
                    engine.execute("CREATE TABLE large_export_test AS (" +
                            "SELECT x as id, 'data_' || x as content, x * 2.5 as value, " +
                            "timestamp_sequence(0, 100000L) as ts " +
                            "FROM long_sequence(50000)" +
                            ")", sqlExecutionContext);
                    params.clear();
                    params.put("fmt", "parquet");
                    params.put("filename", "large_export_test");
                    testHttpClient.assertGetParquet("/exp", 927_594, params, "SELECT * FROM large_export_test");
                });
    }

    @Test
    public void testParquetExportLimit() throws Exception {
        Rnd rnd = TestUtils.generateRandom(LOG);
        TestUtils.assertMemoryLeak(() -> {
            int fragmentation = 300 + rnd.nextInt(100);
            LOG.info().$("=== fragmentation=").$(fragmentation).$();
            int requests = 30;
            int requestExpLimit = 2;
            int requestJsonLimit = 2;

            params.clear();
            params.put("query", "SELECT * FROM multiple_options_test");
            params.put("fmt", "parquet");
            params.put("compression_codec", "gzip");
            params.put("compression_level", "6");
            params.put("row_group_size", "2000");
            params.put("data_page_size", "1024");
            params.put("statistics_enabled", "true");
            params.put("parquet_version", "2");
            params.put("raw_array_encoding", "false");


            try (final TestServerMain serverMain = startWithEnvVariables(
                    DEBUG_FORCE_RECV_FRAGMENTATION_CHUNK_SIZE.getEnvVarName(), String.valueOf(fragmentation),
                    PropertyKey.HTTP_BIND_TO.getEnvVarName(), "0.0.0.0:0",
                    PropertyKey.LINE_TCP_ENABLED.getEnvVarName(), "false",
                    PropertyKey.PG_ENABLED.getEnvVarName(), "false",
                    PropertyKey.HTTP_MIN_ENABLED.getEnvVarName(), "false",
                    PropertyKey.HTTP_EXPORT_CONNECTION_LIMIT.getEnvVarName(), String.valueOf(requestExpLimit),
                    PropertyKey.HTTP_JSON_QUERY_CONNECTION_LIMIT.getEnvVarName(), String.valueOf(requestJsonLimit)
            )) {
                serverMain.execute("CREATE TABLE basic_parquet_test AS (" +
                        "SELECT x as id, 'test_' || x as name, x * 1.5 as value, timestamp_sequence(0, 1000000L) as ts " +
                        "FROM long_sequence(5)" +
                        ")");
                serverMain.execute("CREATE TABLE multiple_options_test AS (SELECT x FROM long_sequence(5000))");

                // Exceed the limit
                ObjList<HttpClient.ResponseHeaders> respHeaders = new ObjList<>();
                ObjList<HttpClient> clients = new ObjList<>();
                int requestLimit = requestExpLimit + 4;

                try {
                    params.clear();
                    params.put("query", "multiple_options_test");
                    params.put("fmt", "parquet");
                    params.put("compression_codec", "gzip");
                    params.put("compression_level", "6");
                    params.put("row_group_size", "2000");
                    params.put("data_page_size", "1024");
                    params.put("statistics_enabled", "true");
                    params.put("parquet_version", "2");
                    params.put("raw_array_encoding", "false");

                    try {
                        for (int i = 0; i < requestLimit; i++) {
                            HttpClient client = HttpClientFactory.newPlainTextInstance();
                            clients.add(client);
                            HttpClient.ResponseHeaders resp = startExport(client, serverMain, params);
                            respHeaders.add(resp);
                        }
                    } finally {
                        for (int i = 0; i < respHeaders.size(); i++) {
                            respHeaders.get(i).await();
                        }
                        for (int i = 0; i < clients.size(); i++) {
                            clients.get(i).close();
                        }
                        clients.clear();
                    }

                    assertEventually(() ->
                            Assert.assertEquals(
                                    0,
                                    serverMain.getActiveConnectionCount(ActiveConnectionTracker.PROCESSOR_EXPORT_HTTP
                                    )
                            )
                    );

                    LOG.info().$("=========== testing limit reached but not exceeded, limit: ").$(requestExpLimit).$();
                    AtomicInteger errors = new AtomicInteger();

                    AtomicInteger connectionExpCount = new AtomicInteger();
                    ObjList<Thread> threads = new ObjList<>();
                    for (int i = 0; i < requestExpLimit; i++) {
                        Thread thread = new Thread(() -> {
                            try {
                                for (int n = 0; n < requests; n++) {
                                    // Http server may take time to close the connection, so we need to wait
                                    // until the active connection count is less than the limit
                                    connectionExpCount.incrementAndGet();
                                    while (serverMain.getActiveConnectionCount(ActiveConnectionTracker.PROCESSOR_EXPORT_HTTP) + connectionExpCount.get() > requestExpLimit) {
                                        Os.pause();
                                    }

                                    try (TestHttpClient client = new TestHttpClient()) {
                                        client.port = serverMain.getHttpServerPort();
                                        CharSequenceObjHashMap<String> params = new CharSequenceObjHashMap<>();
                                        params.put("fmt", "parquet");
                                        params.put("query", "basic_parquet_test");
                                        client.assertGetParquet("/exp", 1345, params, null);
                                    } catch (Throwable ex) {
                                        LOG.error().$(ex.getMessage()).$();
                                        errors.incrementAndGet();
                                        throw ex;
                                    }

                                    connectionExpCount.decrementAndGet();
                                }
                            } catch (Exception e) {
                                LOG.error().$(e.getMessage()).$();
                                errors.incrementAndGet();
                                throw new RuntimeException(e);
                            } finally {
                                Path.clearThreadLocals();
                            }
                        });
                        threads.add(thread);
                    }

                    AtomicInteger connectionJsonCount = new AtomicInteger();
                    for (int i = 0; i < requestJsonLimit; i++) {
                        Thread thread = new Thread(() -> {
                            for (int n = 0; n < requests; n++) {
                                // Http server may take time to close the connection, so we need to wait
                                // until the active connection count is less than the limit
                                connectionJsonCount.incrementAndGet();
                                while (serverMain.getActiveConnectionCount(ActiveConnectionTracker.PROCESSOR_JSON) + connectionJsonCount.get() > requestJsonLimit) {
                                    Os.pause();
                                }

                                try (TestHttpClient client = new TestHttpClient()) {
                                    client.port = serverMain.getHttpServerPort();
                                    client.assertGet("/exec",
                                            "{\"query\":\"basic_parquet_test\",\"columns\":[{\"name\":\"id\",\"type\":\"LONG\"},{\"name\":\"name\",\"type\":\"STRING\"},{\"name\":\"value\",\"type\":\"DOUBLE\"},{\"name\":\"ts\",\"type\":\"TIMESTAMP\"}],\"timestamp\":-1,\"dataset\":[[1,\"test_1\",1.5,\"1970-01-01T00:00:00.000000Z\"],[2,\"test_2\",3.0,\"1970-01-01T00:00:01.000000Z\"],[3,\"test_3\",4.5,\"1970-01-01T00:00:02.000000Z\"],[4,\"test_4\",6.0,\"1970-01-01T00:00:03.000000Z\"],[5,\"test_5\",7.5,\"1970-01-01T00:00:04.000000Z\"]],\"count\":5}",
                                            "basic_parquet_test",
                                            "localhost",
                                            serverMain.getHttpServerPort(),
                                            null,
                                            null,
                                            null
                                    );
                                } catch (Throwable ex) {
                                    LOG.error().$(ex.getMessage()).$();
                                    errors.incrementAndGet();
                                    throw new RuntimeException(ex);
                                }
                                connectionJsonCount.decrementAndGet();
                            }
                        });
                        threads.add(thread);
                    }

                    for (int i = 0; i < threads.size(); i++) {
                        threads.get(i).start();
                    }
                    for (int i = 0; i < threads.size(); i++) {
                        threads.get(i).join();
                    }
                    Assert.assertEquals(0, errors.get());
                } finally {
                    for (int i = 0; i < clients.size(); i++) {
                        clients.get(i).close();
                    }
                }
            }
        });
    }

    @Test
    public void testParquetExportMultiKeyCoveringScanAcrossManyFrames() throws Exception {
        // The multi-key covering merge fills each frame into buffers of its own, and the export
        // frees the frames before the current one after each row group it writes. With frames
        // of 7 rows, row groups of 1, 3, 7, 10 and 1_000 rows end inside, on and past frame
        // edges, and the forced fragmentation suspends the export mid-stream. The no_covering
        // query reads the column files instead of the index sidecar.
        CoveringIndexRecordCursorFactory.setMaxRowsPerFrameForTesting(7);
        try {
            getExportTesterPageFrame()
                    .run((engine, sqlExecutionContext) -> {
                        engine.execute("""
                                CREATE TABLE cov_mk (
                                    ts TIMESTAMP,
                                    sym SYMBOL INDEX TYPE POSTING INCLUDE (b, i, l, d, vc, s, sy, u, arr, bin),
                                    b BOOLEAN, i INT, l LONG, d DOUBLE, vc VARCHAR, s STRING, sy SYMBOL, u UUID, arr DOUBLE[], bin BINARY
                                ) TIMESTAMP(ts) PARTITION BY DAY
                                """, sqlExecutionContext);
                        engine.execute("""
                                INSERT INTO cov_mk SELECT
                                    (x * 600_000_000L)::TIMESTAMP,
                                    CASE x % 3 WHEN 0 THEN 'A' WHEN 1 THEN 'B' ELSE 'C' END,
                                    x % 2 = 0,
                                    CASE WHEN x % 10 = 0 THEN NULL ELSE x::INT END,
                                    x * 1_000_003,
                                    CASE WHEN x % 11 = 0 THEN NULL ELSE x / 7.0 END,
                                    CASE WHEN x % 7 = 0 THEN NULL ELSE 'varchar value ' || x END,
                                    CASE WHEN x % 5 = 0 THEN NULL ELSE 'string ' || x END,
                                    rnd_symbol('x', 'y', 'z', NULL),
                                    rnd_uuid4(),
                                    CASE WHEN x % 13 = 0 THEN NULL ELSE ARRAY[x::DOUBLE, -x::DOUBLE] END,
                                    rnd_bin(1, 32, 1)
                                FROM long_sequence(600)
                                """, sqlExecutionContext);
                        final String[] selects = {
                                // DIRECT_PAGE_FRAME: the encoder reads the covering frames as they are
                                "ts, sym, b, i, l, d, vc, s, sy, u, arr, bin FROM cov_mk WHERE sym IN ('A', 'C')",
                                // PAGE_FRAME_BACKED: a computed column next to columns read from the frames
                                "l + 1 lp, vc, s, arr, bin, ts FROM cov_mk WHERE sym IN ('A', 'C')",
                        };
                        try (
                                TestHttpClient testHttpClient = new TestHttpClient();
                                var sink = new DirectUtf8Sink(16_384)
                        ) {
                            testHttpClient.setKeepConnection(true);
                            int fileIdx = 0;
                            for (String select : selects) {
                                assertQuery("SELECT " + select)
                                        .withEngine(engine)
                                        .withContext(sqlExecutionContext)
                                        .noLeakCheck()
                                        .assertsPlanContaining("CoveringIndex on: sym");
                                for (int rowGroupSize : new int[]{1, 3, 7, 10, 1_000}) {
                                    HttpClient.Request req = testHttpClient.getHttpClient().newRequest("localhost", 9001);
                                    req.GET().url("/exp");
                                    req.query("query", "SELECT " + select);
                                    req.query("fmt", "parquet");
                                    req.query("row_group_size", String.valueOf(rowGroupSize));
                                    sink.clear();
                                    testHttpClient.reqToSink(req, sink, null, null, null, null);
                                    assertParquetMatchesQuery(
                                            engine,
                                            sqlExecutionContext,
                                            sink,
                                            "SELECT /*+ no_covering */ " + select,
                                            "cov_mk_" + fileIdx++ + ".parquet",
                                            "ts"
                                    );
                                }
                            }
                        }
                    });
        } finally {
            CoveringIndexRecordCursorFactory.setMaxRowsPerFrameForTesting(-1);
        }
    }

    @Test
    public void testParquetExportMultiKeyCoveringScanStaysUnderQueryMemoryLimit() throws Exception {
        // The merge fills each frame into buffers of its own: 4096 rows of price, dbl and the
        // symbol key. Sending at most 1 KiB at a time suspends the export at every row group it
        // writes; each time it resumes, the export frees the frames before the current one, so
        // it holds two frames at a time through the 40 frames of the result, under a query memory
        // limit of three and a half. Keeping every frame until the export ends would breach the
        // limit at the fourth.
        final long frameBytes = 4_096L * (Long.BYTES + Double.BYTES + Integer.BYTES);
        CoveringIndexRecordCursorFactory.setMaxRowsPerFrameForTesting(1_000);
        try {
            new HttpQueryTestBuilder()
                    .withTempFolder(root)
                    .withWorkerCount(1)
                    .withHttpServerConfigBuilder(new HttpServerConfigurationBuilder())
                    .withTelemetry(false)
                    .withSendBufferSize(4096)
                    .withForceSendFragmentationChunkSize(1024)
                    .withCopyExportRoot(root + "/export")
                    .withCopyInputRoot(root + "/export")
                    .withQueryMemoryLimitBytes(3 * frameBytes + frameBytes / 2)
                    .run((engine, sqlExecutionContext) -> {
                        engine.execute("CREATE TABLE tm (sym SYMBOL INDEX TYPE POSTING INCLUDE (price, dbl), price LONG, dbl DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY", sqlExecutionContext);
                        // 60_000 rows a second apart, all in one day partition; x % 3 picks the key
                        engine.execute("INSERT INTO tm SELECT CASE x % 3 WHEN 0 THEN 'A' WHEN 1 THEN 'B' ELSE 'C' END, x, x / 2.0, (x * 1_000_000L)::TIMESTAMP FROM long_sequence(60_000)", sqlExecutionContext);
                        final String[] selects = {
                                // DIRECT_PAGE_FRAME
                                "price, dbl FROM tm WHERE sym IN ('A', 'C')",
                                // PAGE_FRAME_BACKED: a computed column next to columns read from the frames
                                "price + 1 p1, dbl FROM tm WHERE sym IN ('A', 'C')",
                                // CURSOR_BASED: a single-key scan exports through its record cursor and
                                // has no page frames to free when it resumes
                                "price, dbl FROM tm WHERE sym = 'A'",
                        };
                        try (
                                TestHttpClient testHttpClient = new TestHttpClient();
                                var sink = new DirectUtf8Sink(16_384)
                        ) {
                            testHttpClient.setKeepConnection(true);
                            for (int s = 0; s < selects.length; s++) {
                                assertQuery("SELECT " + selects[s])
                                        .withEngine(engine)
                                        .withContext(sqlExecutionContext)
                                        .noLeakCheck()
                                        .assertsPlanContaining("CoveringIndex on: sym with: price, dbl");
                                HttpClient.Request req = testHttpClient.getHttpClient().newRequest("localhost", 9001);
                                req.GET().url("/exp");
                                req.query("query", "SELECT " + selects[s]);
                                req.query("fmt", "parquet");
                                req.query("row_group_size", "1000");
                                sink.clear();
                                testHttpClient.reqToSink(req, sink, null, null, null, null);
                                assertParquetMatchesQuery(engine, sqlExecutionContext, sink, "SELECT /*+ no_covering */ " + selects[s], "tm_frames_" + s + ".parquet", null);
                            }
                        }
                    });
        } finally {
            CoveringIndexRecordCursorFactory.setMaxRowsPerFrameForTesting(-1);
        }
    }

    @Test
    public void testParquetExportMultipleOptions() throws Exception {
        getExportTester()
                .run((engine, sqlExecutionContext) -> {
                    engine.execute("CREATE TABLE multiple_options_test AS (SELECT x FROM long_sequence(10))", sqlExecutionContext);

                    params.clear();
                    params.put("query", "SELECT * FROM multiple_options_test");
                    params.put("fmt", "parquet");
                    params.put("compression_codec", "gzip");
                    params.put("compression_level", "6");
                    params.put("row_group_size", "2000");
                    params.put("data_page_size", "1024");
                    params.put("statistics_enabled", "true");
                    params.put("parquet_version", "2");
                    params.put("raw_array_encoding", "false");

                    testHttpClient.assertGet("/exp", "PAR1\u0015\u0006\u0015", params, null, null);
                });
    }

    @Test
    public void testParquetExportOfConvertedColumnClientDisconnectsMidStream() throws Exception {
        // The client drops the connection while /exp streams the rows of a retyped column: the export stops, frees what
        // it holds, the table can be dropped, and the next export of the retyped column runs.
        assertMemoryLeak(() -> getExportTester()
                .runNoLeakCheck(null, (engine, sqlExecutionContext) -> {
                    for (String tableName : new String[]{"big", "nbig"}) {
                        engine.execute("CREATE TABLE " + tableName + " (x INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY", sqlExecutionContext);
                        // 1_000_000 rows on 2024-01-01, one on 2024-01-02
                        engine.execute("INSERT INTO " + tableName + " SELECT x::INT, timestamp_sequence('2024-01-01', 86_400) FROM long_sequence(1_000_001)", sqlExecutionContext);
                    }
                    engine.execute("ALTER TABLE big CONVERT PARTITION TO PARQUET LIST '2024-01-01'", sqlExecutionContext);
                    engine.execute("ALTER TABLE big ALTER COLUMN x TYPE LONG", sqlExecutionContext);
                    engine.execute("ALTER TABLE nbig ALTER COLUMN x TYPE LONG", sqlExecutionContext);
                    assertExportMode(engine, sqlExecutionContext, "SELECT * FROM big", ParquetExportMode.CURSOR_BASED);

                    final HttpClient client = testHttpClient.getHttpClient();
                    final HttpClient.Request req = client.newRequest("localhost", 9001);
                    req.GET().url("/exp").query("query", "SELECT * FROM big");
                    req.query("fmt", "parquet");
                    req.query("row_group_size", "100");
                    try (var ignore = req.send()) {
                        ParquetTestUtils.awaitExportStreamedRows(engine);
                    }
                    client.disconnect();
                    ParquetTestUtils.awaitExportsDrained(engine);

                    try (
                            TestHttpClient httpClient = new TestHttpClient();
                            DirectUtf8Sink sink = new DirectUtf8Sink(16_384)
                    ) {
                        final String query = "SELECT * FROM big WHERE ts >= '2024-01-01T23:59:00'";
                        exportParquet(httpClient, sink, query);
                        assertParquetMatchesQuery(engine, sqlExecutionContext, sink, query.replace("big", "nbig"), "after_disconnect.parquet", "ts");
                    }
                    // the export released its reader of the table
                    engine.execute("DROP TABLE big", sqlExecutionContext);
                }));
    }

    @Test
    public void testParquetExportOfRecompiledPlanFollowsItsDirection() throws Exception {
        // A view redefined between two exports of the same query on one connection makes the cached plan stale, so /exp
        // compiles the query again and routes the new plan by its own direction: a plan that scans backward streams its
        // rows through the cursor exporter, marked descending, rather than reading its page frames ascending, and a
        // plan that scans forward reads its page frames ascending, whatever direction the plan before it took.
        getExportTesterPageFrame()
                .run((engine, sqlExecutionContext) -> {
                    createRetypedTables(engine, sqlExecutionContext);
                    final String query = "SELECT * FROM v";
                    final String[][] definitions = {
                            // the view's definition, the designated timestamp of the file of its export
                            {"SELECT * FROM r", "ts"},
                            {"SELECT * FROM nr ORDER BY ts DESC", null},
                            {"SELECT * FROM nr", "ts"},
                            {"SELECT * FROM r WHERE x > 0 ORDER BY ts DESC", null},
                            {"SELECT x + 1 AS y, ts FROM nr", "ts"},
                            {"SELECT x + 1 AS y, ts FROM nr ORDER BY ts DESC", null},
                    };
                    // A select over a view never exports a projection over page frames, as the view's wrapper hides the
                    // projection, so a column added to the table makes the cached plan of the projection stale.
                    final String projectionQuery = "SELECT x + 1 AS y, ts FROM nr ORDER BY ts DESC";
                    try (
                            TestHttpClient httpClient = new TestHttpClient();
                            DirectUtf8Sink sink = new DirectUtf8Sink(16_384)
                    ) {
                        httpClient.setKeepConnection(true);
                        for (int i = 0; i < definitions.length; i++) {
                            engine.execute("CREATE OR REPLACE VIEW v AS (" + definitions[i][0] + ")", sqlExecutionContext);
                            final String fileName = "recompiled_" + i + ".parquet";
                            try {
                                // Each export after the first one takes the cached plan, which the redefinition made
                                // stale, and writes the rows of the new definition only once it compiled the query
                                // again.
                                exportParquet(httpClient, sink, query);
                                assertParquetMatchesQuery(engine, sqlExecutionContext, sink, definitions[i][0], fileName, definitions[i][1]);
                                assertReadParquetTimestamp(engine, sqlExecutionContext, fileName, definitions[i][1]);
                            } catch (AssertionError e) {
                                throw new AssertionError(definitions[i][0], e);
                            }
                        }

                        exportParquet(httpClient, sink, projectionQuery);
                        assertParquetMatchesQuery(engine, sqlExecutionContext, sink, projectionQuery, "projection_before.parquet", null);
                        engine.execute("ALTER TABLE nr ADD COLUMN extra INT", sqlExecutionContext);
                        try (RecordCursorFactory factory = engine.select(projectionQuery, sqlExecutionContext)) {
                            Assert.assertEquals(ParquetExportMode.PAGE_FRAME_BACKED, ParquetExportMode.determineExportMode(factory, false, sqlExecutionContext));
                            Assert.assertEquals(ParquetExportMode.CURSOR_BASED, ParquetExportMode.determineRecompiledExportMode(factory, sqlExecutionContext));
                        }
                        exportParquet(httpClient, sink, projectionQuery);
                        assertParquetMatchesQuery(engine, sqlExecutionContext, sink, projectionQuery, "projection_after.parquet", null);
                        assertReadParquetTimestamp(engine, sqlExecutionContext, "projection_after.parquet", null);
                    }
                });
    }

    @Test
    public void testParquetExportOfRecompiledPlanNeedingTempTable() throws Exception {
        // A view redefined between two exports of the same query on one connection into a plan that needs a temp table:
        // a LATEST ON over a retyped column, and a backward scan with a BINARY column, which the cursor exporter cannot
        // write. /exp compiles the query again and exports the new plan through a temp table, in the plan's row order.
        // Each pair of exports reads a view of its own, so that no export takes the cached plan of another pair.
        getExportTester()
                .run((engine, sqlExecutionContext) -> {
                    createRetypedTables(engine, sqlExecutionContext);
                    final String[][] definitions = {
                            // the definition that the first export reads, the definition that the second export reads,
                            // the designated timestamp of the second file
                            {"SELECT * FROM r WHERE x > 0", "SELECT * FROM r WHERE s = 'a' LATEST ON ts PARTITION BY s", "ts"},
                            {"SELECT * FROM r WHERE x > 0", "SELECT * FROM tb ORDER BY ts DESC", null},
                    };
                    for (int i = 0; i < definitions.length; i++) {
                        final String viewName = "v" + i;
                        final String query = "SELECT * FROM " + viewName;
                        try (
                                TestHttpClient httpClient = new TestHttpClient();
                                DirectUtf8Sink sink = new DirectUtf8Sink(16_384)
                        ) {
                            httpClient.setKeepConnection(true);
                            engine.execute("CREATE VIEW " + viewName + " AS (" + definitions[i][0] + ")", sqlExecutionContext);
                            assertExportMode(engine, sqlExecutionContext, query, ParquetExportMode.CURSOR_BASED);
                            exportParquet(httpClient, sink, query);
                            assertParquetMatchesQuery(engine, sqlExecutionContext, sink, definitions[i][0], "temp_table_before_" + i + ".parquet", "ts");

                            engine.execute("CREATE OR REPLACE VIEW " + viewName + " AS (" + definitions[i][1] + ")", sqlExecutionContext);
                            // the mode /exp gives the plan it compiles again
                            try (RecordCursorFactory factory = engine.select(query, sqlExecutionContext)) {
                                Assert.assertEquals(
                                        ParquetExportMode.TEMP_TABLE,
                                        ParquetExportMode.determineRecompiledExportMode(factory, sqlExecutionContext)
                                );
                            }
                            final String fileName = "temp_table_after_" + i + ".parquet";
                            exportParquet(httpClient, sink, query);
                            assertParquetMatchesQuery(engine, sqlExecutionContext, sink, definitions[i][1], fileName, definitions[i][2]);
                            assertReadParquetTimestamp(engine, sqlExecutionContext, fileName, definitions[i][2]);
                        } catch (AssertionError e) {
                            throw new AssertionError(definitions[i][0] + " -> " + definitions[i][1], e);
                        }
                    }
                });
    }

    @Test
    public void testParquetExportOfRetypedTableKeepsTempTableForOtherPlans() throws Exception {
        // A plan whose timestamp no table scan guarantees keeps the temp table for a retyped column, and so does a plan
        // with a BINARY column, which the cursor exporter cannot write.
        getExportTester()
                .run((engine, sqlExecutionContext) -> {
                    createRetypedTables(engine, sqlExecutionContext);
                    final String[][] shapes = {
                            // query over r, the same query over nr, the designated timestamp of the file
                            {"SELECT ts, sum(x) sx FROM r SAMPLE BY 1d", "SELECT ts, sum(x) sx FROM nr SAMPLE BY 1d", "ts"},
                            {"SELECT * FROM r WHERE s = 'a' LATEST ON ts PARTITION BY s", "SELECT * FROM nr WHERE s = 'a' LATEST ON ts PARTITION BY s", "ts"},
                            {"SELECT x, ts, row_number() OVER () rn FROM r", "SELECT x, ts, row_number() OVER () rn FROM nr", "ts"},
                            {"SELECT * FROM r ORDER BY other_ts DESC", "SELECT * FROM nr ORDER BY other_ts DESC", null},
                            {"SELECT * FROM rb", "SELECT * FROM rb", "ts"},
                    };
                    try (
                            TestHttpClient httpClient = new TestHttpClient();
                            DirectUtf8Sink sink = new DirectUtf8Sink(16_384)
                    ) {
                        for (int i = 0; i < shapes.length; i++) {
                            final String fileName = "retyped_temp_table_shape_" + i + ".parquet";
                            try {
                                assertExportMode(engine, sqlExecutionContext, shapes[i][0], ParquetExportMode.TEMP_TABLE);
                                exportParquet(httpClient, sink, shapes[i][0]);
                                assertParquetMatchesQuery(engine, sqlExecutionContext, sink, shapes[i][1], fileName, shapes[i][2]);
                                assertReadParquetTimestamp(engine, sqlExecutionContext, fileName, shapes[i][2]);
                            } catch (AssertionError e) {
                                throw new AssertionError(shapes[i][0], e);
                            }
                        }
                    }
                });
    }

    @Test
    public void testParquetExportOfRetypedTableStreamsTableScanShapes() throws Exception {
        // /exp streams the rows of a plan over a retyped column of a Parquet partition through the cursor exporter when
        // the plan has no timestamp or reads the table's designated timestamp through a scan, filter, projection, LIMIT
        // or a sort on it: no temp table. The file holds what the same query returns over nr, which retyped x while
        // every partition was native, designates the timestamp when the rows ascend, and none when they descend.
        getExportTesterPageFrame()
                .run((engine, sqlExecutionContext) -> {
                    createRetypedTables(engine, sqlExecutionContext);
                    final String[][] shapes = {
                            // query over r, the same query over nr, the designated timestamp of the file
                            {"SELECT * FROM r", "SELECT * FROM nr", "ts"},
                            {"SELECT * FROM r ORDER BY ts DESC", "SELECT * FROM nr ORDER BY ts DESC", null},
                            {"SELECT * FROM r WHERE x > 1", "SELECT * FROM nr WHERE x > 1", "ts"},
                            {"SELECT * FROM r WHERE s = 'a' ORDER BY ts DESC", "SELECT * FROM nr WHERE s = 'a' ORDER BY ts DESC", null},
                            {"SELECT * FROM r WHERE s IN ('a', 'b') ORDER BY ts DESC", "SELECT * FROM nr WHERE s IN ('a', 'b') ORDER BY ts DESC", null},
                            {"SELECT x + 1 AS y, ts FROM r", "SELECT x + 1 AS y, ts FROM nr", "ts"},
                            {"SELECT x + 1 AS y, ts FROM r ORDER BY ts DESC", "SELECT x + 1 AS y, ts FROM nr ORDER BY ts DESC", null},
                            {"SELECT * FROM r LIMIT -3", "SELECT * FROM nr LIMIT -3", "ts"},
                            // the multi-key ORDER BY with a negative LIMIT reads the frames and each frame's index
                            // backward, so the sorts order rows that arrive in timestamp order
                            {"SELECT * FROM r WHERE s = 'a' ORDER BY ts, x LIMIT -3", "SELECT * FROM nr WHERE s = 'a' ORDER BY ts, x LIMIT -3", "ts"},
                            {"SELECT * FROM vr", "SELECT * FROM nr", "ts"},
                            {"SELECT * FROM vr WHERE x > 1 ORDER BY ts DESC", "SELECT * FROM nr WHERE x > 1 ORDER BY ts DESC", null},
                            {"SELECT s, sum(x) sx FROM r ORDER BY s", "SELECT s, sum(x) sx FROM nr ORDER BY s", null},
                            {"SELECT x, row_number() OVER () rn FROM r", "SELECT x, row_number() OVER () rn FROM nr", null},
                    };
                    try (
                            TestHttpClient httpClient = new TestHttpClient();
                            DirectUtf8Sink sink = new DirectUtf8Sink(16_384)
                    ) {
                        for (int i = 0; i < shapes.length; i++) {
                            final String fileName = "retyped_shape_" + i + ".parquet";
                            try {
                                assertExportMode(engine, sqlExecutionContext, shapes[i][0], ParquetExportMode.CURSOR_BASED);
                                exportParquet(httpClient, sink, shapes[i][0]);
                                assertParquetMatchesQuery(engine, sqlExecutionContext, sink, shapes[i][1], fileName, shapes[i][2]);
                                assertReadParquetTimestamp(engine, sqlExecutionContext, fileName, shapes[i][2]);
                            } catch (AssertionError e) {
                                throw new AssertionError(shapes[i][0], e);
                            }
                        }
                    }
                });
    }

    @Test
    public void testParquetExportOnlyAcceptsSelectQueries() throws Exception {
        getExportTester()
                .run((engine, sqlExecutionContext) -> {
                    engine.execute("CREATE TABLE ddl_rejection_test AS (SELECT x FROM long_sequence(5))", sqlExecutionContext);

                    CharSequenceObjHashMap<String> params = new CharSequenceObjHashMap<>();
                    params.put("query", "CREATE TABLE another_test AS (SELECT * FROM ddl_rejection_test)");
                    params.put("fmt", "parquet");
                    testHttpClient.assertGet("/exp", "{\"query\":\"CREATE TABLE another_test AS (SELECT * FROM ddl_rejection_test)\",\"error\":\"/exp endpoint only accepts SELECT\",\"position\":0}", params, null, null);
                });
    }

    /**
     * Tests streaming parquet export via page frame cursor with various column types.
     * Uses timestamp filtering to skip rows at the start, which still supports
     * page frame cursor (unlike LIMIT which requires temp table).
     * Uses odd row counts to create unaligned tails for SIMD processing.
     */
    @Test
    public void testParquetExportPageFrameAllTypes() throws Exception {
        getExportTesterPageFrame()
                .run((engine, sqlExecutionContext) -> {
                    // Create table with all fixed-size numeric types
                    // 1000 rows with 1 second intervals = ~16 minutes of data in one partition
                    engine.execute("CREATE TABLE pageframe_test AS (" +
                            "SELECT " +
                            "x::byte as byte_col, " +
                            "x::short as short_col, " +
                            "x::int as int_col, " +
                            "x::long as long_col, " +
                            "(x * 1.5)::float as float_col, " +
                            "x * 1.5 as double_col, " +
                            "cast(null as double) double_null, " +
                            "cast(null as float) float_null, " +
                            "cast(null as int) int_null, " +
                            "cast(null as long) long_null, " +
                            "cast(null as timestamp) timestamp_null, " +
                            "timestamp_sequence('2020-01-01T00:00:00', 1000000L) as ts " +
                            "FROM long_sequence(1000)" +
                            ") timestamp(ts) partition by day", sqlExecutionContext);

                    // Use timestamp filtering to skip rows - this still supports page frame cursor
                    // Each filter skips different number of rows, creating odd result counts
                    String[] queries = {
                            // Skip 1 row (ts > row 1's timestamp), 999 rows result (odd)
                            "SELECT byte_col, int_col, timestamp_null, long_null, int_null, float_null FROM pageframe_test WHERE ts > '2020-01-01T00:00:01'",
                            // Skip 3 rows, 997 rows result (odd)
                            "SELECT * FROM pageframe_test WHERE ts > '2020-01-01T00:00:03'",
                            // Skip 7 rows, 993 rows result (odd)
                            "SELECT * FROM pageframe_test WHERE ts > '2020-01-01T00:00:07'",
                            // Skip 15 rows, 985 rows result (odd)
                            "SELECT * FROM pageframe_test WHERE ts > '2020-01-01T00:00:15'",
                    };

                    // Verify data correctness
                    assertParquetExportDataCorrectness(engine, sqlExecutionContext, queries, queries.length, 99);
                });
    }

    @Test
    public void testParquetExportPageFrameBackedOverParquetPartitions() throws Exception {
        getExportTesterPageFrame()
                .run((engine, sqlExecutionContext) -> {
                    engine.execute("""
                            CREATE TABLE pq_hybrid (ts TIMESTAMP, x LONG, sym SYMBOL, v VARCHAR, s STRING, b BINARY, arr DOUBLE[], d DOUBLE)
                            TIMESTAMP(ts) PARTITION BY DAY WAL
                            """, sqlExecutionContext);
                    engine.execute("""
                            INSERT INTO pq_hybrid
                            SELECT
                                timestamp_sequence('2024-01-01', 3_600_000_000L),
                                x,
                                rnd_symbol('a', 'b', 'c'),
                                rnd_varchar(1, 20, 1),
                                rnd_str(1, 10, 1),
                                rnd_bin(1, 8, 1),
                                rnd_double_array(1, 1),
                                rnd_double(1)
                            FROM long_sequence(100)
                            """, sqlExecutionContext);
                    drainWalQueue(engine);
                    engine.execute("ALTER TABLE pq_hybrid CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-04'", sqlExecutionContext);
                    engine.execute("ALTER TABLE pq_hybrid ADD COLUMN y INT", sqlExecutionContext);
                    engine.execute("INSERT INTO pq_hybrid (ts, x, y) VALUES ('2024-01-05T12:00:00.000000Z', 101, 7)", sqlExecutionContext);
                    drainWalQueue(engine);

                    final String tableQuery = "SELECT ts, x, x * 2 AS x2, sym, v, s, b, arr, d + 1 AS d1, y, y + 1 AS y1 FROM pq_hybrid";
                    final String fileQuery = "SELECT x, x2 + 1 AS x3, v, sym, b, arr FROM read_parquet('pq_hybrid.parquet')";
                    try (
                            SqlCompiler compiler = engine.getSqlCompiler();
                            TestHttpClient testHttpClient = new TestHttpClient();
                            var sink = new DirectUtf8Sink(16_384)
                    ) {
                        assertExportMode(compiler, sqlExecutionContext, tableQuery, ParquetExportMode.PAGE_FRAME_BACKED);
                        exportParquet(testHttpClient, sink, tableQuery);
                        assertParquetMatchesQuery(engine, sqlExecutionContext, sink, tableQuery, "pq_hybrid.parquet", "ts");

                        assertExportMode(compiler, sqlExecutionContext, fileQuery, ParquetExportMode.PAGE_FRAME_BACKED);
                        exportParquet(testHttpClient, sink, fileQuery);
                        assertParquetMatchesQuery(engine, sqlExecutionContext, sink, fileQuery, "pq_hybrid_file.parquet", null);
                    }
                    assertParquetExportDataCorrectness(engine, sqlExecutionContext, new String[]{tableQuery, fileQuery}, 6, 50);
                });
    }

    @Test
    public void testParquetExportPageFrameBackedPreservesDictionaryEncodingAcrossPartitions() throws Exception {
        getExportTesterPageFrame()
                .run((engine, sqlExecutionContext) -> {
                    engine.execute("""
                            CREATE TABLE pageframe_dict_test (
                                metric INT PARQUET(RLE_DICTIONARY),
                                total LONG PARQUET(RLE_DICTIONARY),
                                ts TIMESTAMP
                            ) TIMESTAMP(ts) PARTITION BY DAY
                            """, sqlExecutionContext);
                    engine.execute("""
                            INSERT INTO pageframe_dict_test VALUES
                                (10, 1000, '2020-01-01T00:00:00.000000Z'),
                                (20, 2000, '2020-01-01T01:00:00.000000Z'),
                                (NULL, NULL, '2020-01-01T02:00:00.000000Z'),
                                (10, 1000, '2020-01-02T00:00:00.000000Z'),
                                (30, 3000, '2020-01-02T01:00:00.000000Z'),
                                (NULL, NULL, '2020-01-02T02:00:00.000000Z'),
                                (20, 2000, '2020-01-03T00:00:00.000000Z'),
                                (40, 4000, '2020-01-03T01:00:00.000000Z'),
                                (NULL, NULL, '2020-01-03T02:00:00.000000Z')
                            """, sqlExecutionContext);

                    final String query =
                            "SELECT metric, total, ts, metric + 1 AS computed_metric FROM pageframe_dict_test WHERE ts >= '2020-01-01T00:00:00.000000Z'";
                    final String filename = "pageframe_dict_test.parquet";

                    try (TestHttpClient testHttpClient = new TestHttpClient();
                         var sink = new DirectUtf8Sink(16_384)
                    ) {
                        testHttpClient.setKeepConnection(true);
                        HttpClient.Request req = testHttpClient.getHttpClient().newRequest("localhost", 9001);
                        req.GET().url("/exp");
                        req.query("query", query);
                        req.query("fmt", "parquet");
                        req.query("rmode", "nodelay");
                        testHttpClient.reqToSink(req, sink, null, null, null, null);

                        assertParquetMatchesQuery(engine, sqlExecutionContext, sink, query, filename, "ts");
                        ParquetTestUtils.assertColumnsUseDictionaryEncoding(
                                root + "/export/" + filename,
                                engine.getConfiguration().getFilesFacade(),
                                0,
                                1
                        );
                        ParquetTestUtils.assertColumnsDoNotUseDictionaryEncoding(
                                root + "/export/" + filename,
                                engine.getConfiguration().getFilesFacade(),
                                3
                        );
                    }
                });
    }

    /**
     * Tests streaming parquet export via page frame cursor with BYTE column.
     * Uses timestamp filtering to achieve row offsets while keeping page frame support.
     * Tests various offsets including near SIMD boundaries with odd row counts.
     */
    @Test
    public void testParquetExportPageFrameByteColumn() throws Exception {
        getExportTesterPageFrame()
                .run((engine, sqlExecutionContext) -> {
                    // Create table with byte column, 10000 rows with 1ms intervals
                    engine.execute("CREATE TABLE byte_pageframe_test AS (" +
                            "SELECT " +
                            "x::byte as b, " +
                            "x::int as i, " +
                            "x::long as l, " +
                            "timestamp_sequence('2020-01-01T00:00:00', 1000L) as ts " +
                            "FROM long_sequence(10000)" +
                            ") timestamp(ts) partition by day", sqlExecutionContext);

                    // Use timestamp filtering to skip rows, creating odd result counts
                    // Timestamps are in milliseconds: row N has ts = base + N ms
                    String[] queries = {
                            // Skip 1 row, 9999 rows (odd)
                            "SELECT * FROM byte_pageframe_test WHERE ts > '2020-01-01T00:00:00.001'",
                            // Skip 2 rows, 9998 rows (even) - still tests offset 2
                            "SELECT * FROM byte_pageframe_test WHERE ts > '2020-01-01T00:00:00.002'",
                            // Skip 3 rows, 9997 rows (odd)
                            "SELECT * FROM byte_pageframe_test WHERE ts > '2020-01-01T00:00:00.003'",
                            // Skip 5 rows, 9995 rows (odd)
                            "SELECT * FROM byte_pageframe_test WHERE ts > '2020-01-01T00:00:00.005'",
                            // Skip 127 rows, 9873 rows (odd) - near SIMD boundary
                            "SELECT * FROM byte_pageframe_test WHERE ts > '2020-01-01T00:00:00.127'",
                            // Skip 128 rows, 9872 rows (even) - at SIMD boundary
                            "SELECT * FROM byte_pageframe_test WHERE ts > '2020-01-01T00:00:00.128'",
                            // Skip 129 rows, 9871 rows (odd) - past SIMD boundary
                            "SELECT * FROM byte_pageframe_test WHERE ts > '2020-01-01T00:00:00.129'",
                    };

                    // Verify data correctness
                    assertParquetExportDataCorrectness(engine, sqlExecutionContext, queries, queries.length, 999);
                });
    }

    @Test
    public void testParquetExportPageFrameCircuitBreaker() throws Exception {
        getExportTester()
                .run((engine, sqlExecutionContext) -> {
                    // ~100 daily partitions with 1000 rows each.  The heavy
                    // rnd_str() computation per row makes each page frame
                    // slow enough for the 1ms timeout to trip the breaker.
                    engine.execute("""
                            CREATE TABLE cb_test AS (
                                SELECT x,
                                timestamp_sequence('2024-01-01', 864_000_000L) AS ts
                                FROM long_sequence(100_000)
                            ) TIMESTAMP(ts) PARTITION BY DAY""", sqlExecutionContext);

                    params.clear();
                    // x + 1 forces PAGE_FRAME_BACKED; rnd_str generates
                    // large strings that dominate per-frame cost.
                    params.put("query", "SELECT x + 1 AS cx, rnd_str(500, 1000, 0) AS big, ts FROM cb_test");
                    params.put("fmt", "parquet");
                    params.put("timeout", "1");
                    // With a very short timeout the circuit breaker should trip
                    // during PAGE_FRAME_BACKED export.  Depending on which code
                    // path checks first, the error is either "timeout, query
                    // aborted" (from the page-frame factory) or "cancelled by
                    // user" (from the HTTP exporter).  The server may also just
                    // disconnect.
                    try {
                        testHttpClient.assertGetContains("/exp", "timeout, query aborted", params);
                    } catch (AssertionError ae) {
                        TestUtils.assertContains(ae.getMessage(), "cancelled by user");
                    } catch (HttpClientException e) {
                        String msg = e.getMessage();
                        Assert.assertTrue(
                                "unexpected error: " + msg,
                                msg.contains("peer disconnect") || msg.contains("malformed chunk")
                        );
                    }
                });
    }

    @Test
    public void testParquetExportPageFrameColumnTop() throws Exception {
        getExportTester()
                .run((engine, sqlExecutionContext) -> {
                    // Create a WAL table with data across multiple partitions
                    engine.execute(
                            "CREATE TABLE coltop_test (x LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL",
                            sqlExecutionContext
                    );
                    engine.execute("""
                            INSERT INTO coltop_test VALUES
                                (1, '2024-01-01T00:00:00.000000Z'),
                                (2, '2024-01-01T12:00:00.000000Z'),
                                (3, '2024-01-02T00:00:00.000000Z'),
                                (4, '2024-01-02T12:00:00.000000Z')""", sqlExecutionContext);
                    drainWalQueue(engine);

                    // Add a new column — older partitions will have column tops (page address == 0)
                    engine.execute("ALTER TABLE coltop_test ADD COLUMN y INT", sqlExecutionContext);
                    drainWalQueue(engine);

                    // Insert rows with the new column populated in a new partition
                    engine.execute("""
                            INSERT INTO coltop_test VALUES
                                (5, '2024-01-03T00:00:00.000000Z', 100),
                                (6, '2024-01-03T12:00:00.000000Z', 101)""", sqlExecutionContext);
                    drainWalQueue(engine);

                    // Query with a computed column to force PAGE_FRAME_BACKED mode.
                    // The pass-through column y has a column top (zero page address)
                    // in the 2024-01-01 and 2024-01-02 partitions.
                    String[] queries = {
                            "SELECT x + 1 AS cx, y, ts FROM coltop_test",
                            "SELECT x * 2 AS doubled, y::LONG AS y_long, ts FROM coltop_test",
                    };

                    assertParquetExportDataCorrectness(engine, sqlExecutionContext, queries, queries.length * 3, 50);
                });
    }

    @Test
    public void testParquetExportPageFrameComputedColumns() throws Exception {
        getExportTester()
                .run((engine, sqlExecutionContext) -> {
                    engine.execute("CREATE TABLE hybrid_test AS (" +
                            "SELECT x, x * 2.0 AS dbl_col, " +
                            "timestamp_sequence('2024-01-01', 1_000_000L) AS ts " +
                            "FROM long_sequence(100)" +
                            ") TIMESTAMP(ts) PARTITION BY DAY", sqlExecutionContext);

                    String[] queries = {
                            "SELECT x + 1 AS computed_x, dbl_col, ts FROM hybrid_test",
                            "SELECT x::INT AS x_int, dbl_col::FLOAT AS dbl_float FROM hybrid_test",
                            "SELECT x, x * 3 + 1 AS expr_col FROM hybrid_test WHERE ts > '2024-01-01T00:00:10'",
                    };

                    assertParquetExportDataCorrectness(engine, sqlExecutionContext, queries, queries.length, 50);
                });
    }

    @Test
    public void testParquetExportPageFrameComputedColumnsNulls() throws Exception {
        // PAGE_FRAME_BACKED: NULL values in computed columns across multiple row group
        // boundaries. assertParquetExportDataCorrectness uses random row_group_size,
        // exercising buffer pinning with NULL sentinel values across flushes.
        getExportTester()
                .run((engine, sqlExecutionContext) -> {
                    engine.execute("""
                            CREATE TABLE null_hybrid AS (
                                SELECT
                                    CASE WHEN x % 3 = 0 THEN NULL::INT ELSE x::INT END AS val,
                                    CASE WHEN x % 5 = 0 THEN NULL ELSE rnd_str(3, 8, 0) END AS name,
                                    timestamp_sequence('2024-01-01', 100_000L) AS ts
                                FROM long_sequence(500)
                            ) TIMESTAMP(ts) PARTITION BY HOUR""", sqlExecutionContext);

                    String[] queries = {
                            "SELECT val::LONG AS val_long, name, ts FROM null_hybrid",
                            "SELECT val + 1 AS val_inc, name, ts FROM null_hybrid",
                    };

                    assertParquetExportDataCorrectness(engine, sqlExecutionContext, queries, queries.length * 3, 50);
                });
    }

    @Test
    public void testParquetExportPageFrameCursorBasedNulls() throws Exception {
        // CURSOR_BASED: NULL values in a non-page-frame factory (CROSS JOIN)
        // across multiple row groups. Exercises cursor-based buffer pinning
        // with NULL sentinels for both fixed-size and var-size columns.
        getExportTester()
                .run((engine, sqlExecutionContext) -> {
                    engine.execute("""
                            CREATE TABLE cb_null_a AS (
                                SELECT
                                    CASE WHEN x % 4 = 0 THEN NULL::INT ELSE x::INT END AS a,
                                    CASE WHEN x % 3 = 0 THEN NULL ELSE rnd_str(2, 6, 0) END AS s
                                FROM long_sequence(30)
                            )""", sqlExecutionContext);
                    engine.execute("CREATE TABLE cb_null_b AS (SELECT x AS b FROM long_sequence(10))", sqlExecutionContext);

                    String[] queries = {
                            "SELECT cb_null_a.a, cb_null_b.b, cb_null_a.s FROM cb_null_a CROSS JOIN cb_null_b",
                    };

                    assertParquetExportDataCorrectness(engine, sqlExecutionContext, queries, queries.length * 3, 50);
                });
    }

    @Test
    public void testParquetExportPageFrameDescending() throws Exception {
        getExportTester()
                .run((engine, sqlExecutionContext) -> {
                    engine.execute("""
                            CREATE TABLE desc_test AS (
                                SELECT x, x * 2.0 AS dbl_col,
                                timestamp_sequence('2024-01-01', 1_000_000L) AS ts
                                FROM long_sequence(200)
                            ) TIMESTAMP(ts) PARTITION BY DAY""", sqlExecutionContext);

                    String[] queries = {
                            "SELECT x + 1 AS computed_x, dbl_col, ts FROM desc_test ORDER BY ts DESC",
                            "SELECT x::INT AS x_int, dbl_col::FLOAT AS dbl_float, ts FROM desc_test ORDER BY ts DESC",
                            "SELECT x, x * 3 + 1 AS expr_col, ts FROM desc_test ORDER BY ts DESC",
                    };

                    assertParquetExportDataCorrectness(engine, sqlExecutionContext, queries, queries.length * 3, 50);
                });
    }

    @Test
    public void testParquetExportPageFrameDescendingAfterRecompile() throws Exception {
        getExportTester()
                .run((engine, sqlExecutionContext) -> {
                    engine.execute("""
                            CREATE TABLE recomp_desc AS (
                                SELECT x, x * 2.0 AS dbl_col,
                                timestamp_sequence('2024-01-01', 1_000_000L) AS ts
                                FROM long_sequence(200)
                            ) TIMESTAMP(ts) PARTITION BY DAY""", sqlExecutionContext);

                    // Descending query with expressions → PAGE_FRAME_BACKED mode initially.
                    // The descending override should downgrade it to CURSOR_BASED.
                    String query = "SELECT x + 1 AS computed_x, dbl_col, ts FROM recomp_desc ORDER BY ts DESC";

                    try (TestHttpClient httpClient = new TestHttpClient();
                         var sink = new DirectUtf8Sink(16_384)
                    ) {
                        httpClient.setKeepConnection(true);

                        // First request: succeeds and caches the factory in the connection's select cache.
                        HttpClient.Request req = httpClient.getHttpClient().newRequest("localhost", 9001);
                        req.GET().url("/exp");
                        req.query("query", query);
                        req.query("fmt", "parquet");
                        req.query("row_group_size", "50");
                        sink.clear();
                        httpClient.reqToSink(req, sink, null, null, null, null);
                        assertParquetMatchesQuery(engine, sqlExecutionContext, sink, query, "recomp_first.parquet", null);

                        // ALTER TABLE to change the schema version, making the cached factory stale.
                        engine.execute("ALTER TABLE recomp_desc ADD COLUMN extra_col INT", sqlExecutionContext);

                        // Second request: the stale cached factory triggers
                        // TableReferenceOutOfDateException, causing recompilation.
                        // Without the fix, the descending-to-CURSOR_BASED override is not
                        // re-applied after recompile, so PAGE_FRAME_BACKED produces rows
                        // in storage (ascending) order for pass-through columns.
                        req = httpClient.getHttpClient().newRequest("localhost", 9001);
                        req.GET().url("/exp");
                        req.query("query", query);
                        req.query("fmt", "parquet");
                        req.query("row_group_size", "50");
                        sink.clear();
                        httpClient.reqToSink(req, sink, null, null, null, null);
                        assertParquetMatchesQuery(engine, sqlExecutionContext, sink, query, "recomp_second.parquet", null);
                    }
                });
    }

    @Test
    public void testParquetExportPageFrameFullMaterialization() throws Exception {
        getExportTester()
                .run((engine, sqlExecutionContext) -> {
                    engine.execute("CREATE TABLE fm_t1 (x INT, label STRING)", sqlExecutionContext);
                    engine.execute("CREATE TABLE fm_t2 (id INT, name STRING)", sqlExecutionContext);
                    engine.execute("INSERT INTO fm_t1 VALUES (1, 'alpha'), (2, 'beta'), (3, 'gamma')", sqlExecutionContext);
                    engine.execute("INSERT INTO fm_t2 VALUES (1, 'one'), (2, 'two'), (3, 'three')", sqlExecutionContext);

                    String[] queries = {
                            "SELECT fm_t1.x, fm_t2.name FROM fm_t1 CROSS JOIN fm_t2 WHERE fm_t1.x = fm_t2.id",
                    };

                    assertParquetExportDataCorrectness(engine, sqlExecutionContext, queries, queries.length, 50);
                });
    }

    @Test
    public void testParquetExportPageFrameHybridSymbol() throws Exception {
        getExportTester()
                .run((engine, sqlExecutionContext) -> {
                    engine.execute("CREATE TABLE sym_test AS (" +
                            "SELECT x, rnd_symbol('A','B','C') AS sym, " +
                            "timestamp_sequence('2024-01-01', 1_000_000L) AS ts " +
                            "FROM long_sequence(100)" +
                            ") TIMESTAMP(ts) PARTITION BY DAY", sqlExecutionContext);

                    // sym is pass-through, x + 1 is computed: exercises hybrid path with symbols
                    String[] queries = {
                            "SELECT sym, x + 1 AS next_x FROM sym_test",
                    };

                    assertParquetExportDataCorrectness(engine, sqlExecutionContext, queries, queries.length, 50);
                });
    }

    @Test
    public void testParquetExportPageFrameMultipleRowGroups() throws Exception {
        getExportTester()
                .run((engine, sqlExecutionContext) -> {
                    engine.execute("""
                            CREATE TABLE rg_test AS (
                                SELECT x, x * 2.0 AS dbl_col,
                                timestamp_sequence('2024-01-01', 100_000L) AS ts
                                FROM long_sequence(5000)
                            ) TIMESTAMP(ts) PARTITION BY HOUR""", sqlExecutionContext);

                    String[] queries = {
                            "SELECT x + 1 AS computed_x, dbl_col, ts FROM rg_test",
                            "SELECT x::INT AS x_int, dbl_col::FLOAT AS dbl_float, ts FROM rg_test",
                            // Computed STRING column: exercises var-size buffer pinning in PAGE_FRAME_BACKED
                            "SELECT x::STRING AS str_x, dbl_col, ts FROM rg_test",
                    };

                    // Use a small max_row_group to force multiple row groups
                    assertParquetExportDataCorrectness(engine, sqlExecutionContext, queries, queries.length * 3, 200);
                });
    }

    @Test
    public void testParquetExportPageFramePostingIndexCoveringScanMultiWorker() throws Exception {
        // Regression for "posting index cursor closed off the reader's owning thread"
        // (AssertionError under -ea). A POSTING-indexed covering scan (symbol IN (...))
        // exported as parquet drives the MultiKeyCoveringPageFrameCursor. On a multi-worker
        // HTTP server the export streams across worker threads and
        // HttpConnectionContext.reset() closes the page-frame cursor on a worker other than
        // the one that opened the posting index cursor. Cursor.close() used to assert
        // same-thread and abort the close, leaking the reader; it now detects the off-thread
        // close via AbstractPostingIndexReader.isOperatingThread() and releases the cursor's
        // buffers directly instead of re-pooling. getExportTester() pins workerCount=1,
        // which hides the migration; this test uses several workers so the close can land
        // off the operating thread. The builder is hand-rolled rather than chained off
        // getExportTester() because the helper also injects randomized 1-1024-byte forced
        // send/recv fragmentation (documented slow on Mac/Windows), which this 300k-row,
        // 4-client test cannot afford; the fixed 2048-byte send buffer already fragments
        // the stream enough to force suspend/resume migrations.
        new HttpQueryTestBuilder()
                .withTempFolder(root)
                .withWorkerCount(4)
                .withHttpServerConfigBuilder(new HttpServerConfigurationBuilder())
                .withTelemetry(false)
                .withSendBufferSize(2048)
                .withCopyExportRoot(root + "/export")
                .withCopyInputRoot(root + "/export")
                .run((engine, sqlExecutionContext) -> {
                    engine.execute("""
                            CREATE TABLE deriv (
                                symbol SYMBOL INDEX TYPE POSTING INCLUDE (open, high, low, close, volume, timestamp),
                                open DOUBLE, high DOUBLE, low DOUBLE, close DOUBLE, volume DOUBLE,
                                timestamp TIMESTAMP
                            ) TIMESTAMP(timestamp) PARTITION BY MONTH""", sqlExecutionContext);
                    // 8 symbols spread over several monthly partitions; enough rows that the
                    // parquet stream fragments and resumes across workers.
                    engine.execute("""
                            INSERT INTO deriv
                            SELECT 'S' || (x % 8),
                                rnd_double(), rnd_double(), rnd_double(), rnd_double(), rnd_double(),
                                timestamp_sequence('2025-01-01T00:00:00.000000Z', 60_000_000L)
                            FROM long_sequence(300_000)""", sqlExecutionContext);

                    final String query = "SELECT timestamp, open, high, low, close, symbol FROM deriv " +
                            "WHERE symbol IN ('S0','S1','S2','S3','S4','S5','S6','S7')";

                    final int threadCount = 4;
                    final CyclicBarrier barrier = new CyclicBarrier(threadCount);
                    final AtomicInteger successCount = new AtomicInteger();
                    final AtomicInteger errorCount = new AtomicInteger();
                    final Thread[] threads = new Thread[threadCount];
                    for (int i = 0; i < threadCount; i++) {
                        final int threadId = i;
                        threads[i] = new Thread(() -> {
                            HttpClient client = null;
                            try {
                                barrier.await();
                                client = HttpClientFactory.newPlainTextInstance();
                                HttpClient.Request req = client.newRequest("localhost", 9001);
                                req.GET().url("/exp")
                                        .query("query", query)
                                        .query("fmt", "parquet")
                                        .query("filename", "posting_covering_" + threadId);
                                try (var respHeaders = req.send()) {
                                    respHeaders.await();
                                    TestUtils.assertEquals("200", respHeaders.getStatusCode());
                                    respHeaders.getResponse().discard();
                                    successCount.incrementAndGet();
                                }
                            } catch (Throwable e) {
                                errorCount.incrementAndGet();
                                LOG.error().$("export client failed: ").$(e).$();
                            } finally {
                                Misc.free(client);
                                Path.clearThreadLocals();
                            }
                        });
                        threads[i].start();
                    }
                    for (Thread thread : threads) {
                        thread.join();
                    }

                    Assert.assertEquals("Expected no failed parquet exports", 0, errorCount.get());
                    Assert.assertEquals("Expected all parquet exports to succeed", threadCount, successCount.get());

                    // The concurrent phase proves the connections survive; this phase
                    // proves the exported bytes and the plans. The IN list drives
                    // MultiKeyCoveringPageFrameCursor and the single literal drives
                    // SingleKeyCoveringPageFrameCursor -- both park partially-drained
                    // posting cursors across fragments, and on a multi-worker server a
                    // single /exp request is enough for the parquet copy to close them
                    // off the operating thread.
                    final String singleKeyQuery = "SELECT timestamp, open, high, low, close, symbol FROM deriv " +
                            "WHERE symbol = 'S3'";
                    final String[] verifyQueries = {query, singleKeyQuery};
                    for (String verifyQuery : verifyQueries) {
                        assertQuery(verifyQuery)
                                .withEngine(engine)
                                .withContext(sqlExecutionContext)
                                .noLeakCheck()
                                .assertsPlanContaining("CoveringIndex on: symbol");
                    }
                    try (
                            TestHttpClient testHttpClient = new TestHttpClient();
                            DirectUtf8Sink sink = new DirectUtf8Sink(1 << 20)
                    ) {
                        for (int i = 0; i < verifyQueries.length; i++) {
                            HttpClient.Request req = testHttpClient.getHttpClient().newRequest("localhost", 9001);
                            req.GET().url("/exp")
                                    .query("query", verifyQueries[i])
                                    .query("fmt", "parquet");
                            sink.clear();
                            testHttpClient.reqToSink(req, sink, null, null, null, null);
                            assertParquetMatchesQuery(
                                    engine,
                                    sqlExecutionContext,
                                    sink,
                                    verifyQueries[i],
                                    "posting_covering_verify_" + i + ".parquet",
                                    "timestamp"
                            );
                        }
                    }
                });
    }

    @Test
    public void testParquetExportCoveringScanShapes() throws Exception {
        // Regression for covering scans exporting all-null covered columns to parquet. A
        // single-key scan (sym = 'x') produces metadata-only page frames -- covered columns are
        // decoded on the async reduce workers -- so every zero-copy export route that reads raw
        // frame addresses (DIRECT_PAGE_FRAME and PAGE_FRAME_BACKED) shipped placeholders. Each
        // shape below reaches a different route: a bare projection with a computed column reaches
        // PAGE_FRAME_BACKED, a query through a view reaches it via StaleViewCheckFactory (whose
        // getBaseFactory() skips its own base), and a var-size covered column falls to
        // CURSOR_BASED. The multi-key (IN-list) merge materializes eagerly and stays on
        // DIRECT_PAGE_FRAME -- exercised here with a var-size covered column, the shape most
        // likely to hide a latent eager-materialization gap. All must match the source query.
        getExportTester()
                .run((engine, sqlExecutionContext) -> {
                    engine.execute("""
                            CREATE TABLE deriv (
                                symbol SYMBOL INDEX TYPE POSTING INCLUDE (open, note, timestamp),
                                open DOUBLE, note VARCHAR,
                                timestamp TIMESTAMP
                            ) TIMESTAMP(timestamp) PARTITION BY MONTH""", sqlExecutionContext);
                    engine.execute("""
                            INSERT INTO deriv
                            SELECT 'S' || (x % 8), rnd_double(), rnd_varchar(1, 20, 1),
                                timestamp_sequence('2025-01-01T00:00:00.000000Z', 3_600_000_000L)
                            FROM long_sequence(20_000)""", sqlExecutionContext);
                    engine.execute("CREATE VIEW deriv_v AS SELECT timestamp, symbol, open, note FROM deriv", sqlExecutionContext);

                    final String[] queries = {
                            // single-key projection with a computed column over the covering scan -> PAGE_FRAME_BACKED
                            "SELECT symbol, open + 1 AS o FROM deriv WHERE symbol = 'S3'",
                            // single-key query through a view -> StaleViewCheckFactory wraps the covering scan directly
                            "SELECT timestamp, symbol, open, note FROM deriv_v WHERE symbol = 'S3'",
                            // single-key var-size covered column -> CURSOR_BASED
                            "SELECT symbol, note FROM deriv WHERE symbol = 'S3'",
                            // multi-key var-size covered column -> DIRECT_PAGE_FRAME (eager merge)
                            "SELECT timestamp, symbol, note FROM deriv WHERE symbol IN ('S1', 'S3')",
                    };
                    // the designated timestamp read_parquet() reports for each export
                    final String[] timestamps = {null, "timestamp", null, "timestamp"};
                    try (
                            TestHttpClient testHttpClient = new TestHttpClient();
                            DirectUtf8Sink sink = new DirectUtf8Sink(1 << 20)
                    ) {
                        for (int i = 0; i < queries.length; i++) {
                            assertQuery(queries[i])
                                    .withEngine(engine)
                                    .withContext(sqlExecutionContext)
                                    .noLeakCheck()
                                    .assertsPlanContaining("CoveringIndex on: symbol");

                            HttpClient.Request req = testHttpClient.getHttpClient().newRequest("localhost", 9001);
                            req.GET().url("/exp")
                                    .query("query", queries[i])
                                    .query("fmt", "parquet");
                            sink.clear();
                            testHttpClient.reqToSink(req, sink, null, null, null, null);
                            assertParquetMatchesQuery(
                                    engine,
                                    sqlExecutionContext,
                                    sink,
                                    queries[i],
                                    "covering_shape_" + i + ".parquet",
                                    timestamps[i]
                            );
                        }
                    }
                });
    }

    @Test
    public void testParquetExportPageFrameRecreatedViewAfterCache() throws Exception {
        // A cached plan exports through getPageFrameCursor() rather than getCursor(), so the
        // stale-view check has to run there too. Without it the cached plan outlives a DROP VIEW
        // and CREATE VIEW, and goes on exporting the old body's rows.
        getExportTester()
                .run((engine, sqlExecutionContext) -> {
                    engine.execute(
                            "CREATE TABLE recreated_t (ts TIMESTAMP, symbol SYMBOL) TIMESTAMP(ts) PARTITION BY DAY",
                            sqlExecutionContext
                    );
                    engine.execute("""
                            INSERT INTO recreated_t VALUES
                                ('2024-01-01T00:00:00.000000Z', 'AAPL'),
                                ('2024-01-01T00:00:01.000000Z', 'MSFT')""", sqlExecutionContext);
                    engine.execute("CREATE VIEW recreated_v AS (SELECT ts, symbol FROM recreated_t)", sqlExecutionContext);

                    final String query = "SELECT * FROM recreated_v";
                    try (
                            TestHttpClient httpClient = new TestHttpClient();
                            var sink = new DirectUtf8Sink(16_384)
                    ) {
                        httpClient.setKeepConnection(true);
                        // The second request is served from the connection's select cache.
                        for (int i = 0; i < 2; i++) {
                            exportParquet(httpClient, sink, query);
                            assertParquetMatchesQuery(engine, sqlExecutionContext, sink, query, "recreated_before_" + i + ".parquet", "ts");
                        }

                        engine.execute("DROP VIEW recreated_v", sqlExecutionContext);
                        engine.execute(
                                "CREATE VIEW recreated_v AS (SELECT ts, symbol FROM recreated_t WHERE symbol = 'AAPL')",
                                sqlExecutionContext
                        );

                        exportParquet(httpClient, sink, query);
                        assertParquetMatchesQuery(engine, sqlExecutionContext, sink, query, "recreated_after.parquet", "ts");
                    }
                });
    }

    @Test
    public void testParquetExportPageFrameVarcharAndArrayColumns() throws Exception {
        getExportTester()
                .run((engine, sqlExecutionContext) -> {
                    engine.execute("""
                            CREATE TABLE vca_test AS (
                                SELECT x,
                                rnd_varchar(1, 15, 1) AS vc_col,
                                rnd_double_array(1, 5) AS arr_col,
                                timestamp_sequence('2024-01-01', 1_000_000L) AS ts
                                FROM long_sequence(200)
                            ) TIMESTAMP(ts) PARTITION BY DAY""", sqlExecutionContext);

                    // x + 1 forces PAGE_FRAME_BACKED; vc_col and arr_col are pass-through
                    String[] queries = {
                            "SELECT x + 1 AS computed_x, vc_col, arr_col, ts FROM vca_test",
                            "SELECT x * 2 AS doubled, vc_col, ts FROM vca_test",
                            "SELECT x + 1 AS computed_x, arr_col FROM vca_test",
                    };

                    assertParquetExportDataCorrectness(engine, sqlExecutionContext, queries, queries.length * 3, 50);
                });
    }

    @Test
    public void testParquetExportParquetVersionInvalid() throws Exception {
        getExportTester()
                .run((engine, sqlExecutionContext) -> {
                    engine.execute("CREATE TABLE version_invalid_test AS (SELECT x FROM long_sequence(5))", sqlExecutionContext);

                    CharSequenceObjHashMap<String> params = new CharSequenceObjHashMap<>();
                    params.put("query", "SELECT * FROM version_invalid_test");
                    params.put("fmt", "parquet");
                    params.put("parquet_version", "3");

                    String expectedError = "{\"query\":\"SELECT * FROM version_invalid_test\",\"error\":\"invalid parquet version: 3, supported versions: 1, 2\",\"position\":0}";
                    testHttpClient.assertGet("/exp", expectedError, params, null, null);

                    params.put("parquet_version", "not_a_number");
                    expectedError = "{\"query\":\"SELECT * FROM version_invalid_test\",\"error\":\"invalid parquet version:not_a_number\",\"position\":0}";
                    testHttpClient.assertGet("/exp", expectedError, params, null, null);
                });
    }

    @Test
    public void testParquetExportParquetVersionValid() throws Exception {
        getExportTester()
                .run((engine, sqlExecutionContext) -> {
                    engine.execute("CREATE TABLE version_valid_test AS (SELECT x FROM long_sequence(5))", sqlExecutionContext);

                    CharSequenceObjHashMap<String> params = new CharSequenceObjHashMap<>();
                    params.put("fmt", "parquet");
                    params.put("parquet_version", "1");
                    testHttpClient.assertGetParquet("/exp", 404, params, "SELECT * FROM version_valid_test");
                    params.put("parquet_version", "2");
                    testHttpClient.assertGetParquet("/exp", 399, params, "SELECT * FROM version_valid_test");
                });
    }

    @Test
    public void testParquetExportPartitionByRejected() throws Exception {
        getExportTester()
                .run((engine, sqlExecutionContext) -> {
                    engine.execute("CREATE TABLE partition_by_test AS (SELECT x FROM long_sequence(5))", sqlExecutionContext);

                    CharSequenceObjHashMap<String> params = new CharSequenceObjHashMap<>();
                    params.put("query", "SELECT * FROM partition_by_test");
                    params.put("fmt", "parquet");
                    params.put("partition_by", "x");

                    String expectedError = "{\"query\":\"SELECT * FROM partition_by_test\",\"error\":\"partitionBy is temporarily not supported:x\",\"position\":0}";
                    testHttpClient.assertGet("/exp", expectedError, params, null, null);
                });
    }

    @Test
    public void testParquetExportReadOnlyHttp() throws Exception {
        Rnd rnd = TestUtils.generateRandom(LOG);
        TestUtils.assertMemoryLeak(() -> {
            int fragmentation = 300 + rnd.nextInt(100);
            LOG.info().$("=== fragmentation=").$(fragmentation).$();
            try (final TestServerMain serverMain = startWithEnvVariables(
                    DEBUG_FORCE_RECV_FRAGMENTATION_CHUNK_SIZE.getEnvVarName(), String.valueOf(fragmentation),
                    PropertyKey.HTTP_BIND_TO.getEnvVarName(), "0.0.0.0:0",
                    PropertyKey.LINE_TCP_ENABLED.getEnvVarName(), "false",
                    PropertyKey.PG_ENABLED.getEnvVarName(), "false",
                    PropertyKey.HTTP_SECURITY_READONLY.getEnvVarName(), "true",
                    PropertyKey.QUERY_TRACING_ENABLED.getEnvVarName(), "false",
                    PropertyKey.DEBUG_HTTP_FORCE_SEND_FRAGMENTATION_CHUNK_SIZE.getEnvVarName(), Integer.toString(fragmentation),
                    PropertyKey.DEBUG_HTTP_FORCE_RECV_FRAGMENTATION_CHUNK_SIZE.getEnvVarName(), Integer.toString(fragmentation),
                    PropertyKey.CAIRO_SQL_COPY_EXPORT_ROOT.getEnvVarName(), exportRoot
            )) {
                serverMain.execute("CREATE TABLE basic_parquet_test AS (" +
                        "SELECT x as id, 'test_' || x as name, x * 1.5 as value, timestamp_sequence(0, 1000000L) as ts " +
                        "FROM long_sequence(5)" +
                        ")");

                try (var httpClient = new TestHttpClient()) {
                    httpClient.assertGetParquet(serverMain.getHttpServerPort(), "/exp", "200", 1345, "basic_parquet_test");
                }
            }
        });
    }

    @Test
    public void testParquetExportReportsExceptionWithoutMessage() throws Exception {
        // a failure that carries no message reports its class rather than "null"
        final AtomicBoolean isFailing = new AtomicBoolean(true);
        final FilesFacade ff = new TestFilesFacadeImpl() {
            @Override
            public int mkdirs(Path path, int mode) {
                if (isFailing.get() && path.toString().contains("zzz.copy.")) {
                    throw new RuntimeException();
                }
                return super.mkdirs(path, mode);
            }
        };
        getExportTester()
                .withFilesFacade(ff)
                .run((engine, sqlExecutionContext) -> {
                    engine.execute("CREATE TABLE unnamed_failure AS (SELECT x FROM long_sequence(3))", sqlExecutionContext);
                    final String query = "SELECT x, from_base64('QUJD') b FROM unnamed_failure";
                    final CharSequenceObjHashMap<String> params = new CharSequenceObjHashMap<>();
                    params.put("query", query);
                    params.put("fmt", "parquet");
                    testHttpClient.assertGet(
                            "/exp",
                            "{\"query\":\"" + query + "\",\"error\":\"java.lang.RuntimeException\",\"position\":0}",
                            params,
                            null,
                            null
                    );

                    isFailing.set(false);
                    try (TestHttpClient httpClient = new TestHttpClient(); var sink = new DirectUtf8Sink(16_384)) {
                        exportParquet(httpClient, sink, query);
                        assertParquetMatchesQuery(engine, sqlExecutionContext, sink, query, "unnamed_failure.parquet", null);
                    }
                });
    }

    @Test
    public void testParquetExportResumability() throws Exception {
        getExportTester()
                .run((engine, sqlExecutionContext) -> {
                    // Create a larger dataset to test resumable sending
                    engine.execute("CREATE TABLE resumable_parquet_test AS (" +
                            "SELECT x as id, 'data_' || x as content, x * 2.5 as value, " +
                            "timestamp_sequence(0, 100000L) as ts " +
                            "FROM long_sequence(1000)" +
                            ")", sqlExecutionContext);

                    CharSequenceObjHashMap<String> params = new CharSequenceObjHashMap<>();
                    params.put("query", "select * from resumable_parquet_test");
                    params.put("fmt", "parquet");
                    params.put("filename", "resumable_test");

                    // This test verifies that the parquet export can be properly initiated
                    // The actual resumable functionality is tested at the HTTP processor level
                    testHttpClient.assertGet("/exp", "PAR1\u0015\u0000\u0015", params, null, null);
                });
    }

    @Test
    public void testParquetExportRowGroupSizeInvalid() throws Exception {
        getExportTester()
                .run((engine, sqlExecutionContext) -> {
                    engine.execute("CREATE TABLE row_group_invalid_test AS (SELECT x FROM long_sequence(5))", sqlExecutionContext);

                    CharSequenceObjHashMap<String> params = new CharSequenceObjHashMap<>();
                    params.put("query", "SELECT * FROM row_group_invalid_test");
                    params.put("fmt", "parquet");
                    params.put("row_group_size", "not_a_number");

                    String expectedError = "{\"query\":\"SELECT * FROM row_group_invalid_test\",\"error\":\"invalid row group size:not_a_number\",\"position\":0}";
                    testHttpClient.assertGet("/exp", expectedError, params, null, null);
                });
    }

    @Test
    public void testParquetExportRowGroupSizeValid() throws Exception {
        getExportTester()
                .run((engine, sqlExecutionContext) -> {
                    engine.execute("CREATE TABLE row_group_valid_test AS (SELECT x FROM long_sequence(5000))", sqlExecutionContext);

                    params.clear();
                    params.put("query", "SELECT * FROM row_group_valid_test");
                    params.put("fmt", "parquet");
                    params.put("row_group_size", "1000");
                    testHttpClient.assertGetParquet("/exp", 22_051, params, "SELECT * FROM row_group_valid_test");

                    params.put("row_group_size", "5000");
                    testHttpClient.assertGetParquet("/exp", 21_020, params, "SELECT * FROM row_group_valid_test");

                    params.put("row_group_size", "5010");
                    testHttpClient.assertGetParquet("/exp", 21_020, params, "SELECT * FROM row_group_valid_test");

                    params.put("row_group_size", "1500");
                    testHttpClient.assertGetParquet("/exp", 21_804, params, "SELECT * FROM row_group_valid_test");

                    params.put("row_group_size", "1510");
                    testHttpClient.assertGetParquet("/exp", 21_804, params, "SELECT * FROM row_group_valid_test");
                });
    }

    @Test
    public void testParquetExportStatisticsEnabled() throws Exception {
        getExportTester()
                .run((engine, sqlExecutionContext) -> {
                    engine.execute("CREATE TABLE statistics_test AS (SELECT x FROM long_sequence(5))", sqlExecutionContext);

                    params.clear();
                    params.put("fmt", "parquet");
                    params.put("statistics_enabled", "true");
                    testHttpClient.assertGetParquet("/exp", 404, params, "SELECT * FROM statistics_test");

                    params.put("statistics_enabled", "false");
                    testHttpClient.assertGetParquet("/exp", 288, params, "SELECT * FROM statistics_test");
                });
    }

    @Test
    public void testParquetExportTempTableForComputedBinary() throws Exception {
        // a computed BINARY column rides no page frame path, so the export materializes a temp table
        getExportTester()
                .run((engine, sqlExecutionContext) -> {
                    engine.execute(
                            "CREATE TABLE computed_bin AS (SELECT x, timestamp_sequence(0, 1_000_000L) ts FROM long_sequence(5)) TIMESTAMP(ts) PARTITION BY DAY",
                            sqlExecutionContext
                    );
                    final String query = "SELECT x, from_base64('QUJD') b, ts FROM computed_bin";
                    try (
                            SqlCompiler compiler = engine.getSqlCompiler();
                            TestHttpClient httpClient = new TestHttpClient();
                            var sink = new DirectUtf8Sink(16_384)
                    ) {
                        assertExportMode(compiler, sqlExecutionContext, query, ParquetExportMode.TEMP_TABLE);
                        exportParquet(httpClient, sink, query);
                        assertParquetMatchesQuery(engine, sqlExecutionContext, sink, query, "computed_bin.parquet", "ts");
                    }
                });
    }

    @Test
    public void testParquetExportTempTableKeepsParquetEncodingsOfEveryType() throws Exception {
        // /exp encodes a temp table with its streaming writer, which takes the setting of each column from the
        // metadata of the temp table. The BINARY column of a select without page frames routes the export there.
        getExportTester()
                .run((engine, sqlExecutionContext) -> {
                    ParquetTestUtils.createTableWithParquetSettingPerType(engine, sqlExecutionContext, "ty");
                    final String query = "SELECT * FROM ty CROSS JOIN long_sequence(1)";
                    assertExportMode(engine, sqlExecutionContext, query, ParquetExportMode.TEMP_TABLE);
                    try (
                            TestHttpClient httpClient = new TestHttpClient();
                            var sink = new DirectUtf8Sink(16_384)
                    ) {
                        exportParquet(httpClient, sink, query);
                        assertParquetMatchesQuery(engine, sqlExecutionContext, sink, query, "ty.parquet", "ts");
                    }
                    ParquetTestUtils.assertColumnsUseParquetSettingPerType(
                            root + "/export/ty.parquet",
                            engine.getConfiguration().getFilesFacade()
                    );
                });
    }

    @Test
    public void testParquetExportTimeout() throws Exception {
        getExportTester()
                .run((_, _) -> {
                    params.clear();
                    params.put("query", "generate_series(0, '9999-01-01', '1U')");
                    params.put("fmt", "parquet");
                    params.put("timeout", "1");
                    // With direct export, data may start streaming before the timeout
                    // fires, causing the server to disconnect rather than send an error.
                    try {
                        testHttpClient.assertGetContains("/exp", "timeout, query aborted", params);
                    } catch (AssertionError ae) {
                        // Depending on timing, the exporter may detect the timeout and cancel the query, resulting in a different error message.  Accept either.
                        TestUtils.assertContains(ae.getMessage(), "cancelled by user");
                    } catch (HttpClientException e) {
                        String msg = e.getMessage();
                        Assert.assertTrue(
                                "unexpected error: " + msg,
                                msg.contains("peer disconnect") || msg.contains("malformed chunk")
                        );
                    }
                });
    }

    @Test
    public void testParquetExportTimeoutNodelay() throws Exception {
        getExportTester()
                .run((_, _) -> {
                    params.clear();
                    params.put("query", "generate_series(0, '9999-01-01', '1U')");
                    params.put("fmt", "parquet");
                    params.put("timeout", "1");
                    params.put("rmode", "nodelay");

                    try {
                        testHttpClient.assertGetContains("/exp", "nothing", params);
                        Assert.fail();
                    } catch (HttpClientException e) {
                        String msg = e.getMessage();
                        Assert.assertTrue(
                                "unexpected error: " + msg,
                                msg.contains("peer disconnect") || msg.contains("malformed chunk")
                        );
                    }

                });
    }

    @Test
    public void testParquetExportViewOverConvertedColumn() throws Exception {
        // Regression test for #7807. An export through a view over a Parquet partition with a
        // column whose type changed since took the zero-copy path, which hands the encoder the
        // column in its old layout: here, the raw STRING bytes as LONG values.
        getExportTester()
                .run((engine, sqlExecutionContext) -> {
                    engine.execute(
                            "CREATE TABLE converted_t (c STRING, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY",
                            sqlExecutionContext
                    );
                    engine.execute("""
                            INSERT INTO converted_t
                            SELECT (x * 1_000_003)::STRING, timestamp_sequence('2024-01-01T00:00:00.000000Z', 28_800_000_000)
                            FROM long_sequence(6)""", sqlExecutionContext);
                    engine.execute("ALTER TABLE converted_t CONVERT PARTITION TO PARQUET LIST '2024-01-01'", sqlExecutionContext);
                    engine.execute("ALTER TABLE converted_t ALTER COLUMN c TYPE LONG", sqlExecutionContext);
                    engine.execute("CREATE VIEW converted_v AS (SELECT * FROM converted_t)", sqlExecutionContext);

                    final String query = "SELECT * FROM converted_v";
                    try (
                            TestHttpClient httpClient = new TestHttpClient();
                            var sink = new DirectUtf8Sink(16_384)
                    ) {
                        exportParquet(httpClient, sink, query);
                        assertParquetMatchesQuery(engine, sqlExecutionContext, sink, query, "converted_view.parquet", "ts");
                        assertQuery("SELECT * FROM read_parquet('converted_view.parquet')")
                                .withEngine(engine)
                                .withContext(sqlExecutionContext)
                                .noLeakCheck()
                                .expectSize()
                                .timestamp("ts")
                                .columnType(0, ColumnType.LONG)
                                .returns("""
                                        c\tts
                                        1000003\t2024-01-01T00:00:00.000000Z
                                        2000006\t2024-01-01T08:00:00.000000Z
                                        3000009\t2024-01-01T16:00:00.000000Z
                                        4000012\t2024-01-02T00:00:00.000000Z
                                        5000015\t2024-01-02T08:00:00.000000Z
                                        6000018\t2024-01-02T16:00:00.000000Z
                                        """);
                    }
                });
    }

    @Test
    public void testParquetExportViewOverConvertedColumnKeepsParquetEncodings() throws Exception {
        // An export through a view over a Parquet partition with a retyped column streams its rows through the cursor
        // exporter, with no temp table: ascending with a designated timestamp, descending without one. Each column
        // keeps its PARQUET(...) setting.
        getExportTesterPageFrame()
                .run((engine, sqlExecutionContext) -> {
                    engine.execute("""
                            CREATE TABLE converted_t (
                                metric INT PARQUET(RLE_DICTIONARY),
                                c INT,
                                total LONG PARQUET(DELTA_BINARY_PACKED, ZSTD(3)),
                                ts TIMESTAMP
                            ) TIMESTAMP(ts) PARTITION BY DAY""", sqlExecutionContext);
                    engine.execute("""
                            INSERT INTO converted_t VALUES
                                (10, 1, 1000, '2024-01-01T00:00:00.000000Z'),
                                (20, 2, 2000, '2024-01-01T08:00:00.000000Z'),
                                (NULL, 3, NULL, '2024-01-01T16:00:00.000000Z'),
                                (10, 4, 1000, '2024-01-02T00:00:00.000000Z'),
                                (30, 5, 3000, '2024-01-02T08:00:00.000000Z'),
                                (NULL, 6, NULL, '2024-01-02T16:00:00.000000Z'),
                                (20, 7, 2000, '2024-01-03T00:00:00.000000Z'),
                                (40, 8, 4000, '2024-01-03T08:00:00.000000Z'),
                                (NULL, 9, NULL, '2024-01-03T16:00:00.000000Z')
                            """, sqlExecutionContext);
                    engine.execute("ALTER TABLE converted_t CONVERT PARTITION TO PARQUET LIST '2024-01-01'", sqlExecutionContext);
                    engine.execute("ALTER TABLE converted_t ALTER COLUMN c TYPE LONG", sqlExecutionContext);
                    engine.execute("CREATE VIEW converted_v AS (SELECT * FROM converted_t)", sqlExecutionContext);

                    final String[] queries = {"SELECT * FROM converted_v", "SELECT * FROM converted_v ORDER BY ts DESC"};
                    final String[] timestampColumns = {"ts", null};
                    final FilesFacade ff = engine.getConfiguration().getFilesFacade();
                    for (int i = 0; i < queries.length; i++) {
                        final String query = queries[i];
                        assertExportMode(engine, sqlExecutionContext, query, ParquetExportMode.CURSOR_BASED);
                        final String fileName = "converted_settings_" + i + ".parquet";
                        try (
                                TestHttpClient httpClient = new TestHttpClient();
                                var sink = new DirectUtf8Sink(16_384)
                        ) {
                            exportParquet(httpClient, sink, query);
                            assertParquetMatchesQuery(engine, sqlExecutionContext, sink, query, fileName, timestampColumns[i]);
                        }
                        assertReadParquetTimestamp(engine, sqlExecutionContext, fileName, timestampColumns[i]);
                        final String parquetPath = root + "/export/" + fileName;
                        ParquetTestUtils.assertColumnsUseDictionaryEncoding(parquetPath, ff, 0);
                        ParquetTestUtils.assertColumnsUseEncoding(parquetPath, ff, ParquetEncoding.ENCODING_DELTA_BINARY_PACKED, 2);
                        // c has no setting, so it keeps the LONG default, PLAIN
                        ParquetTestUtils.assertColumnsDoNotUseDictionaryEncoding(parquetPath, ff, 1);
                        ParquetTestUtils.assertColumnsDoNotUseEncoding(parquetPath, ff, ParquetEncoding.ENCODING_DELTA_BINARY_PACKED, 1);
                        ParquetTestUtils.assertColumnMaxDefLevel(parquetPath, ff, 3, 0);
                    }
                });
    }

    @Test
    public void testParquetExportWithMultipleDataTypes() throws Exception {
        getExportTester()
                .run((engine, sqlExecutionContext) -> {
                    String tableName = "multi_type_parquet_test_" + System.currentTimeMillis();
                    engine.execute("CREATE TABLE " + tableName + " AS (" +
                            "SELECT " +
                            "x::int as int_col, " +
                            "x::long as long_col, " +
                            "x * 1.5 as double_col, " +
                            "(x % 2) = 0 as bool_col, " +
                            "'str_' || x as str_col, " +
                            "cast('sym_' || (x % 3) as symbol) as sym_col, " +
                            "timestamp_sequence(0, 1000000L) as ts_col " +
                            "FROM long_sequence(3)" +
                            ")", sqlExecutionContext);


                    testHttpClient.assertGetParquet("/exp", 2192, tableName);
                });
    }

    @Test
    public void testParquetExportWithPivot() throws Exception {
        getExportTester()
                .run((engine, sqlExecutionContext) -> {
                    engine.execute("CREATE TABLE monthly_sales (empid INT, amount INT, month SYMBOL)", sqlExecutionContext);
                    engine.execute("INSERT INTO monthly_sales VALUES " +
                            "(1, 10000, 'JAN'), (1, 400, 'JAN'), (2, 4500, 'JAN'), (2, 35000, 'JAN'), " +
                            "(1, 5000, 'FEB'), (1, 3000, 'FEB'), (2, 200, 'FEB'), (2, 90500, 'FEB'), " +
                            "(1, 6000, 'MAR'), (1, 5000, 'MAR'), (2, 2500, 'MAR'), (2, 9500, 'MAR')", sqlExecutionContext);
                    // Keep-alive holds the connection open across the two requests, so use a local
                    // client rather than the shared static testHttpClient -- as the other keep-alive
                    // tests in this class do. Try-with-resources closes the local client even if an
                    // assertion throws, so a failure here cannot strand keep-alive state and a socket
                    // on the shared client and bleed a descriptor into another test's leak check.
                    try (TestHttpClient client = new TestHttpClient()) {
                        client.setKeepConnection(true);
                        client.assertGetParquet(
                                "/exp",
                                1219,
                                "monthly_sales PIVOT (SUM(amount) FOR month IN (select distinct month from monthly_sales order by month) GROUP BY empid) ORDER BY empid"
                        );
                        engine.execute("INSERT INTO monthly_sales VALUES (3, 9000, 'APRIL')", sqlExecutionContext);
                        client.setKeepConnection(false);
                        client.assertGetParquet(
                                "/exp",
                                1512,
                                "monthly_sales PIVOT (SUM(amount) FOR month IN (select distinct month from monthly_sales order by month) GROUP BY empid) ORDER BY empid"
                        );
                    }
                });
    }

    private static void assertExportMode(
            SqlCompiler compiler,
            SqlExecutionContext sqlExecutionContext,
            String query,
            ParquetExportMode expectedExportMode
    ) throws Exception {
        try (RecordCursorFactory factory = compiler.compile(query, sqlExecutionContext).getRecordCursorFactory()) {
            Assert.assertEquals(query, expectedExportMode, ParquetExportMode.determineExportMode(factory, false, sqlExecutionContext));
        }
    }

    private static void assertExpExplainRecompilesAfterConcurrentDdl(
            CairoEngine engine,
            SqlExecutionContext sqlExecutionContext,
            String explainSql,
            String concurrentDdl,
            String expectedCsv
    ) throws Exception {
        final CountDownLatch compiled = new CountDownLatch(1);
        final CountDownLatch altered = new CountDownLatch(1);
        final AtomicLong requestThreadId = new AtomicLong(-1);
        final AtomicInteger requestCompileCount = new AtomicInteger();
        engine.getSqlCompilerPool().setPoolListener((_, thread, _, event, _, _) -> {
            if (event != PoolListener.EV_RETURN) {
                return;
            }
            if (requestThreadId.compareAndSet(-1, thread)) {
                // /exp hands its compiler back once it has compiled the statement and before it
                // opens the cursor. Hold the request there until the concurrent DDL commits.
                requestCompileCount.incrementAndGet();
                compiled.countDown();
                try {
                    Assert.assertTrue("concurrent DDL did not finish", altered.await(30, TimeUnit.SECONDS));
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new AssertionError(e);
                }
            } else if (requestThreadId.get() == thread) {
                requestCompileCount.incrementAndGet();
            }
        });
        try (
                TestHttpClient httpClient = new TestHttpClient();
                ExecutorService executor = Executors.newSingleThreadExecutor()
        ) {
            final Future<String> response = executor.submit(() -> {
                HttpClient.Request req = httpClient.getHttpClient().newRequest("localhost", 9001);
                req.GET().url("/exp").query("query", explainSql);
                return httpClient.reqToSink(req, httpClient.getSink(), null, null, null, null);
            });
            try {
                Assert.assertTrue("/exp did not compile the statement", compiled.await(30, TimeUnit.SECONDS));
                engine.execute(concurrentDdl, sqlExecutionContext);
            } finally {
                altered.countDown();
            }
            final String statusCode = response.get(30, TimeUnit.SECONDS);
            Assert.assertEquals("unexpected /exp response: " + httpClient.getSink(), "200", statusCode);
            TestUtils.assertEquals(expectedCsv, httpClient.getSink());
            // one compile ahead of the DDL and one recompile after it
            Assert.assertEquals(2, requestCompileCount.get());
        } finally {
            engine.getSqlCompilerPool().setPoolListener(null);
        }
    }

    private static void assertExportMode(
            CairoEngine engine,
            SqlExecutionContext sqlExecutionContext,
            String query,
            ParquetExportMode expectedMode
    ) throws SqlException {
        try (RecordCursorFactory factory = engine.select(query, sqlExecutionContext)) {
            final boolean isDescending = factory.getScanDirection() == RecordCursorFactory.SCAN_DIRECTION_BACKWARD;
            Assert.assertEquals(query, expectedMode, ParquetExportMode.determineExportMode(factory, isDescending, sqlExecutionContext));
        }
    }

    // Asserts that read_parquet() designates the given column of the file as its timestamp, or none for null.
    private static void assertReadParquetTimestamp(
            CairoEngine engine,
            SqlExecutionContext sqlExecutionContext,
            String fileName,
            @Nullable String timestampColumn
    ) throws SqlException {
        try (RecordCursorFactory factory = engine.select("SELECT * FROM read_parquet('" + fileName + "')", sqlExecutionContext)) {
            final int expectedTimestampIndex = timestampColumn == null ? -1 : factory.getMetadata().getColumnIndex(timestampColumn);
            Assert.assertEquals(fileName + ": designated timestamp", expectedTimestampIndex, factory.getMetadata().getTimestampIndex());
        }
    }

    /**
     * Creates the tables and views of ParquetTestUtils.createRetypedTables(); tb, whose b is BINARY; and rb, whose x
     * turns from INT to LONG over a Parquet partition, next to a BINARY column.
     */
    private static void createRetypedTables(CairoEngine engine, SqlExecutionContext sqlExecutionContext) throws SqlException {
        ParquetTestUtils.createRetypedTables(engine, sqlExecutionContext, "");
        ParquetTestUtils.createBinaryTableToRetype(engine, sqlExecutionContext, "tb", "");
        ParquetTestUtils.createBinaryTableToRetype(engine, sqlExecutionContext, "rb", "");
        ParquetTestUtils.retypeColumnX(engine, sqlExecutionContext, "rb", true);
    }

    // hsym's sym holds 36 symbols and NULL in every 5th row; hdim's symbol map holds two of them and one other.
    private static void createSymbolTables(CairoEngine engine, SqlExecutionContext sqlExecutionContext) throws SqlException {
        engine.execute("CREATE TABLE hsym (sym SYMBOL, k SYMBOL, v INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY", sqlExecutionContext);
        engine.execute(
                "INSERT INTO hsym SELECT CASE WHEN x % 5 = 0 THEN NULL ELSE 'sym' || (x % 37) END, 'k' || (x % 3), x::INT,"
                        + " timestamp_sequence('2024-01-01', 60_000_000L) FROM long_sequence(2_000)",
                sqlExecutionContext
        );
        engine.execute("CREATE TABLE hdim (sym SYMBOL, w INT)", sqlExecutionContext);
        engine.execute("INSERT INTO hdim VALUES ('sym1', 1), ('sym2', 2), ('other', 3)", sqlExecutionContext);
    }

    private static @NotNull FutureTask<Void> startCancelThread(CairoEngine engine, SqlExecutionContext sqlExecutionContext) {
        FutureTask<Void> task = new FutureTask<>(() -> {
            try {
                final long[] copyID = new long[1];
                assertEventually(() -> {
                    copyID[0] = engine.getCopyExportContext().getActiveExportId();
                    Assert.assertNotEquals("export did not start", -1, copyID[0]);
                });
                Os.sleep(500);

                StringSink sink = new StringSink();
                Numbers.appendHex(sink, copyID[0], true);
                String copyIDStr = sink.toString();
                sink.clear();
                sink.put("COPY '").put(copyIDStr).put("' CANCEL;");
                new QueryAssertion(engine, sqlExecutionContext, () -> {
                }, sink.toString())
                        .noLeakCheck()
                        .returnsOnce("id\tstatus\n" +
                                copyIDStr + "\tcancelled\n");
                assertEventually(() -> Assert.assertEquals("export was not cancelled", -1, engine.getCopyExportContext().getActiveExportId()));
                return null;
            } finally {
                Path.clearThreadLocals();
            }
        });
        new Thread(task).start();
        return task;
    }

    private static HttpClient.ResponseHeaders startExport(
            HttpClient client,
            TestServerMain serverMain,
            @Nullable CharSequenceObjHashMap<String> queryParams
    ) {
        HttpClient.Request req = client.newRequest("localhost", serverMain.getHttpServerPort());
        req.GET().url("/exp");
        req.query("query", "multiple_options_test");
        if (queryParams != null) {
            for (int i = 0, n = queryParams.size(); i < n; i++) {
                CharSequence name = queryParams.keys().getQuick(i);
                req.query(name, queryParams.get(name));
            }
        }
        return req.send();
    }

    private void assertParquetExportDataCorrectness(
            CairoEngine engine,
            SqlExecutionContext sqlExecutionContext,
            String[] queries,
            int iterations,
            int max_row_group
    ) throws Exception {
        String[] hostnames = {"localhost", "127.0.0.1"};
        int hostnameIndex = 0;
        try (TestHttpClient testHttpClient = new TestHttpClient();
             var sink = new DirectUtf8Sink(16_384)
        ) {
            testHttpClient.setKeepConnection(true);
            for (int i = 0; i < iterations; i++) {
                int index = rnd.nextInt(queries.length);
                if (rnd.nextInt(100) < 5) {
                    hostnameIndex = 1 - hostnameIndex;
                }

                // Export to Parquet
                HttpClient.Request req = testHttpClient.getHttpClient().newRequest(hostnames[hostnameIndex], 9001);
                req.GET().url("/exp");
                String query = queries[index];
                req.query("query", query);
                req.query("fmt", "parquet");
                if (rnd.nextBoolean()) {
                    req.query("rmode", "nodelay");
                }
                req.query("row_group_size", String.valueOf(10 + rnd.nextInt(max_row_group)));
                sink.clear();
                testHttpClient.reqToSink(req, sink, null, null, null, null);
                int bytesReceived = sink.size();

                // Save to file
                String filename = "test_export_" + i + ".parquet";
                Path path = Path.getThreadLocal(root);
                path.concat("export").concat(filename).$();
                Files.mkdirs(path, engine.getConfiguration().getMkDirMode());
                long fd = Files.openRW(path.$(), CairoConfiguration.O_NONE);
                try {
                    Files.truncate(fd, bytesReceived);
                    long bytesWritten = Files.write(fd, sink.ptr(), bytesReceived, 0);
                    Assert.assertEquals(bytesReceived, bytesWritten);
                } finally {
                    Files.close(fd);
                }

                final StringSink expected = new StringSink();
                TestUtils.printSql(engine, sqlExecutionContext, query, expected);
                // The queries differ in their designated timestamps, so the assertion takes the
                // one read_parquet() reports and checks that the rows follow it.
                assertQuery("read_parquet('" + filename + "')")
                        .withEngine(engine)
                        .withContext(sqlExecutionContext)
                        .noLeakCheck()
                        .expectSize()
                        .inferTimestamp()
                        .returns(expected);
            }
        }
    }

    private void assertParquetExportTaskClosesBeforeTrackerCursor(boolean closeState) throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final AtomicBoolean taskCleanupCalled = new AtomicBoolean();
            final AtomicBoolean trackerCursorClosed = new AtomicBoolean();
            try (ExportQueryProcessorState state = new ExportQueryProcessorState(null, null)) {
                state.setTaskAndCursorForTest(
                        new CopyExportRequestTask() {
                            @Override
                            public void clear() {
                                onTaskCleanup();
                                super.clear();
                            }

                            @Override
                            public void close() {
                                onTaskCleanup();
                                super.close();
                            }

                            private void onTaskCleanup() {
                                if (taskCleanupCalled.compareAndSet(false, true)) {
                                    Assert.assertFalse(
                                            "export task must close before its tracker cursor closes",
                                            trackerCursorClosed.get()
                                    );
                                }
                            }
                        },
                        new NoRandomAccessRecordCursor() {
                            @Override
                            public void close() {
                                trackerCursorClosed.set(true);
                            }

                            @Override
                            public Record getRecord() {
                                return null;
                            }

                            @Override
                            public SymbolTable getSymbolTable(int columnIndex) {
                                return null;
                            }

                            @Override
                            public boolean hasNext() {
                                return false;
                            }

                            @Override
                            public SymbolTable newSymbolTable(int columnIndex) {
                                return null;
                            }

                            @Override
                            public long preComputedStateSize() {
                                return 0;
                            }

                            @Override
                            public long size() {
                                return 0;
                            }

                            @Override
                            public void toTop() {
                            }
                        }
                );

                if (closeState) {
                    state.close();
                } else {
                    state.clear();
                }
                Assert.assertTrue("export task cleanup callback must run", taskCleanupCalled.get());
                Assert.assertTrue("tracker cursor must close during state cleanup", trackerCursorClosed.get());
            }
        });
    }

    /**
     * Writes {@code parquetData} to {@code filename} and asserts that {@code read_parquet()} of
     * the file returns the rows of {@code query}: the exported query, or a variant of it that
     * reads the table another way. {@code timestamp} names the designated timestamp
     * {@code read_parquet()} reports, or is null when it reports none. The export keeps the
     * designated timestamp of an ascending query, and {@code read_parquet()} reports none for a
     * descending one.
     */
    private void assertParquetMatchesQuery(
            CairoEngine engine,
            SqlExecutionContext sqlExecutionContext,
            DirectUtf8Sink parquetData,
            String query,
            String filename,
            @Nullable String timestamp
    ) throws Exception {
        int bytesReceived = parquetData.size();
        Path path = Path.getThreadLocal(root);
        path.concat("export").concat(filename).$();
        Files.mkdirs(path, engine.getConfiguration().getMkDirMode());
        long fd = Files.openRW(path.$(), CairoConfiguration.O_NONE);
        try {
            Files.truncate(fd, bytesReceived);
            long bytesWritten = Files.write(fd, parquetData.ptr(), bytesReceived, 0);
            Assert.assertEquals(bytesReceived, bytesWritten);
        } finally {
            Files.close(fd);
        }

        final StringSink expected = new StringSink();
        TestUtils.printSql(engine, sqlExecutionContext, query, expected);
        assertQuery("read_parquet('" + filename + "')")
                .withEngine(engine)
                .withContext(sqlExecutionContext)
                .noLeakCheck()
                .expectSize()
                .timestamp(timestamp)
                .returns(expected);
    }

    private void assertReadParquet(
            CairoEngine engine,
            SqlExecutionContext sqlExecutionContext,
            String fileName,
            String expectedRows
    ) throws Exception {
        assertQuery("read_parquet('" + fileName + "')")
                .withEngine(engine)
                .withContext(sqlExecutionContext)
                .noLeakCheck()
                .expectSize()
                .returns(expectedRows);
    }

    private void exportParquet(TestHttpClient httpClient, DirectUtf8Sink sink, String query) {
        HttpClient.Request req = httpClient.getHttpClient().newRequest("localhost", 9001);
        req.GET().url("/exp");
        req.query("query", query);
        req.query("fmt", "parquet");
        sink.clear();
        httpClient.reqToSink(req, sink, null, null, null, null);
    }

    private HttpQueryTestBuilder getExportTester() {
        return new HttpQueryTestBuilder()
                .withTempFolder(root)
                .withWorkerCount(1)
                .withHttpServerConfigBuilder(new HttpServerConfigurationBuilder())
                .withTelemetry(false)
                .withForceRecvFragmentationChunkSize(Math.max(1, rnd.nextInt(1024)))
                .withForceSendFragmentationChunkSize(Math.max(1, rnd.nextInt(1024)))
                .withSendBufferSize(Math.max(1024, rnd.nextInt(4099)))
                .withCopyExportRoot(root + "/export")
                .withCopyInputRoot(root + "/export");
    }

    /**
     * Returns an export tester configured with a FilesFacade that fails if
     * temp tables (zzz.copy.*) are created. This ensures the page frame
     * export path is used instead of copying to a temp table.
     */
    private HttpQueryTestBuilder getExportTesterPageFrame() {
        FilesFacade noTempTableFacade = new TestFilesFacadeImpl() {
            @Override
            public int mkdirs(Path path, int mode) {
                if (path.toString().contains("zzz.copy.")) {
                    Assert.fail("Expected page frame export but temp table directory was created: " + path);
                }
                return super.mkdirs(path, mode);
            }

            @Override
            public long openAppend(LPSZ name) {
                checkNoTempTable(name);
                return super.openAppend(name);
            }

            @Override
            public long openCleanRW(LPSZ name, long size) {
                checkNoTempTable(name);
                return super.openCleanRW(name, size);
            }

            @Override
            public long openRW(LPSZ name, int opts) {
                checkNoTempTable(name);
                return super.openRW(name, opts);
            }

            private void checkNoTempTable(LPSZ name) {
                if (name.toString().contains("zzz.copy.")) {
                    Assert.fail("Expected page frame export but temp table was created: " + name);
                }
            }
        };

        return new HttpQueryTestBuilder()
                .withTempFolder(root)
                .withWorkerCount(1)
                .withHttpServerConfigBuilder(new HttpServerConfigurationBuilder())
                .withTelemetry(false)
                .withForceRecvFragmentationChunkSize(Math.max(1, rnd.nextInt(1024)))
                .withForceSendFragmentationChunkSize(Math.max(1, rnd.nextInt(1024)))
                .withSendBufferSize(Math.max(1024, rnd.nextInt(4099)))
                .withCopyExportRoot(root + "/export")
                .withCopyInputRoot(root + "/export")
                .withFilesFacade(noTempTableFacade);
    }
}
