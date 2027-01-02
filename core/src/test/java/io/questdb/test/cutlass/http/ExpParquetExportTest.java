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
import io.questdb.cairo.read.ScanReadMode;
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
import io.questdb.cutlass.parquet.HybridColumnMaterializer;
import io.questdb.cutlass.parquet.ParquetExportMode;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.QueryPendingException;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.batch.BatchTestHooks;
import io.questdb.griffin.engine.table.CoveringIndexRecordCursorFactory;
import io.questdb.griffin.engine.table.parquet.ParquetEncoding;
import io.questdb.mp.continuation.FiberWaitCoordinator;
import io.questdb.mp.continuation.TaskWait;
import io.questdb.network.NetworkFacade;
import io.questdb.network.NetworkFacadeImpl;
import io.questdb.std.CharSequenceObjHashMap;
import io.questdb.std.Chars;
import io.questdb.std.Files;
import io.questdb.std.FilesFacade;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.Os;
import io.questdb.std.PerQueryMemoryTrackerProvider;
import io.questdb.std.Rnd;
import io.questdb.std.Unsafe;
import io.questdb.std.str.DirectUtf8Sink;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.Path;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8StringSink;
import io.questdb.std.str.Utf8s;
import io.questdb.test.AbstractBootstrapTest;
import io.questdb.test.AbstractTest;
import io.questdb.test.QueryAssertion;
import io.questdb.test.TestServerMain;
import io.questdb.test.cairo.DefaultTestCairoConfiguration;
import io.questdb.test.cairo.Overrides;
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

import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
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
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.LongSupplier;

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
                    testHttpClient.assertGetParquet("/exp", 1346, "basic_parquet_test");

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
    public void testExportComputedShortVarcharFrames() throws Exception {
        // A computed VARCHAR value of at most 9 bytes or NULL, and a NULL array, take no bytes in the data buffer
        // of the column, only in its aux buffer. The export holds the computed values of a frame until it writes
        // the row group that the last rows of the frame land in. Table t has five days of 1000 rows and one of
        // 300, which the export reads as frames of the same rows, natively and from Parquet partitions of
        // 1000-row row groups. In row groups of 1500 rows, the writer still holds rows of a frame when the
        // export computes the next one.
        getExportTester()
                .run(newExportConfiguration(1000, () -> 0), (HttpQueryTestBuilder.HttpClientCode) (engine, sqlExecutionContext) -> {
                    engine.execute("CREATE TABLE t (sym SYMBOL, v VARCHAR, x LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY", sqlExecutionContext);
                    // Row i holds x = i + 1, and v takes 16 bytes.
                    engine.execute("""
                            INSERT INTO t SELECT 's' || x, (x + 100_000)::VARCHAR || '-long-tail', x, timestamp_sequence('2024-01-01', 86_400_000)
                            FROM long_sequence(5_300)""", sqlExecutionContext);
                    final String[] queries = {
                            "SELECT ts, sym::VARCHAR s FROM t",
                            // Days 2 and 5 compute NULL.
                            "SELECT ts, CASE WHEN ts IN '2024-01-02' OR ts IN '2024-01-05' THEN NULL ELSE sym::VARCHAR END s FROM t",
                            // Values of 6 bytes on day 1, and of 16 bytes after it.
                            "SELECT ts, CASE WHEN x > 1000 THEN left(v, 30) ELSE left(v, 6) END w FROM t",
                            // NULL arrays on day 1, and arrays after it.
                            "SELECT ts, CASE WHEN x > 1000 THEN ARRAY[x::DOUBLE, 1.0] END a FROM t"
                    };
                    for (int i = 0; i < queries.length; i++) {
                        assertExportMatchesQuery(engine, sqlExecutionContext, queries[i], ParquetExportMode.PAGE_FRAME_BACKED, ParquetExportMode.BATCH_COLUMNS, 1500, "short_native_" + i);
                    }

                    engine.execute("ALTER TABLE t CONVERT PARTITION TO PARQUET LIST '2024-01-01', '2024-01-02', '2024-01-04'", sqlExecutionContext);
                    assertQuery("SELECT name, numRows, isParquet FROM table_partitions('t')")
                            .withEngine(engine)
                            .withContext(sqlExecutionContext)
                            .noLeakCheck()
                            .noRandomAccess()
                            .expectSize()
                            .returns("""
                                    name\tnumRows\tisParquet
                                    2024-01-01\t1000\ttrue
                                    2024-01-02\t1000\ttrue
                                    2024-01-03\t1000\tfalse
                                    2024-01-04\t1000\ttrue
                                    2024-01-05\t1000\tfalse
                                    2024-01-06\t300\tfalse
                                    """);
                    for (int i = 0; i < queries.length; i++) {
                        assertExportMatchesQuery(engine, sqlExecutionContext, queries[i], ParquetExportMode.PAGE_FRAME_BACKED, ParquetExportMode.BATCH_COLUMNS, 1500, "short_parquet_" + i);
                    }

                    // A covering index scan of several keys merges the rows of the keys in each partition into a
                    // frame, here of about 667 rows.
                    engine.execute(
                            "CREATE TABLE tc (sym SYMBOL INDEX TYPE POSTING INCLUDE (ts), ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY",
                            sqlExecutionContext
                    );
                    engine.execute(
                            "INSERT INTO tc SELECT 's' || (x % 3), timestamp_sequence('2024-01-01', 86_400_000) FROM long_sequence(6_000)",
                            sqlExecutionContext
                    );
                    final String coveringQuery = "SELECT ts, sym::VARCHAR s FROM tc WHERE sym IN ('s1', 's2')";
                    assertQuery(coveringQuery)
                            .withEngine(engine)
                            .withContext(sqlExecutionContext)
                            .noLeakCheck()
                            .withBatchPlanContaining("Index Scan", "covering index: sym")
                            .assertsPlanContaining("CoveringIndex");
                    assertExportMatchesQuery(engine, sqlExecutionContext, coveringQuery, ParquetExportMode.PAGE_FRAME_BACKED, ParquetExportMode.BATCH_COLUMNS, 1500, "short_covering");
                });
    }

    @Test
    public void testExportCutOffWhileParkedLogsCancelled() throws Exception {
        // A client that stops reading parks the export until the socket drains. When the connection
        // drops instead, sys.copy_export_log must end the export as cancelled, as it does when the
        // server notices the drop on a send. The facade forces the order: the first send of each
        // response finds the socket full, and the send that resumes the response finds the peer gone.
        final AtomicInteger sendCount = new AtomicInteger();
        final AtomicBoolean isPeerGone = new AtomicBoolean(true);
        final NetworkFacade nf = new NetworkFacadeImpl() {
            @Override
            public int sendRaw(long fd, long buffer, int bufferLen) {
                if (sendCount.getAndIncrement() == 0) {
                    return 0;
                }
                return isPeerGone.get() ? -1 : super.sendRaw(fd, buffer, bufferLen);
            }
        };
        new HttpQueryTestBuilder()
                .withTempFolder(root)
                .withWorkerCount(1)
                .withHttpServerConfigBuilder(new HttpServerConfigurationBuilder().withNetwork(nf))
                .withTelemetry(false)
                .withCopyExportRoot(root + "/export")
                .withCopyInputRoot(root + "/export")
                .run((engine, sqlExecutionContext) -> {
                    engine.execute("""
                            CREATE TABLE cut AS (
                                SELECT x, rnd_bin(4, 8, 0) b, timestamp_sequence(0, 1_000_000) ts FROM long_sequence(1_000)
                            ) TIMESTAMP(ts) PARTITION BY DAY""", sqlExecutionContext);
                    final String streamed = """
                            phase\tstatus\tmessage
                            stream_sending_data\tstarted\t
                            stream_sending_data\tcancelled\t
                            """;
                    assertExportCutOff(engine, sqlExecutionContext, sendCount, "SELECT x, ts FROM cut", ParquetExportMode.DIRECT_PAGE_FRAME, ParquetExportMode.BATCH_COLUMNS, streamed);
                    assertExportCutOff(engine, sqlExecutionContext, sendCount, "SELECT x + 1 x1, ts FROM cut", ParquetExportMode.PAGE_FRAME_BACKED, ParquetExportMode.BATCH_COLUMNS, streamed);
                    assertExportCutOff(engine, sqlExecutionContext, sendCount, "SELECT cut.x, cut.ts FROM cut CROSS JOIN long_sequence(1)", ParquetExportMode.CURSOR_BASED, ParquetExportMode.BATCH_COLUMNS, streamed);
                    // The parked export keeps its temp table, and the cut-off drops it.
                    assertExportCutOff(
                            engine,
                            sqlExecutionContext,
                            sendCount,
                            "SELECT cut.x, cut.b FROM cut CROSS JOIN long_sequence(1)",
                            ParquetExportMode.TEMP_TABLE,
                            ParquetExportMode.TEMP_TABLE,
                            """
                                    phase\tstatus\tmessage
                                    populating_data_to_temp_table\tstarted\t
                                    populating_data_to_temp_table\tfinished\t
                                    stream_sending_data\tstarted\t
                                    dropping_temp_table\tstarted\t
                                    dropping_temp_table\tfinished\t
                                    stream_sending_data\tcancelled\t
                                    """
                    );

                    // An export that resumes once the client reads again logs no cancellation.
                    isPeerGone.set(false);
                    sendCount.set(0);
                    try (TestHttpClient httpClient = new TestHttpClient(); DirectUtf8Sink sink = new DirectUtf8Sink(16_384)) {
                        exportParquet(httpClient, sink, "SELECT x, ts FROM cut");
                        assertParquetMatchesQuery(engine, sqlExecutionContext, sink, "SELECT x, ts FROM cut", "cut_resumed.parquet", "ts");
                    }
                    Assert.assertTrue(sendCount.get() > 1);
                    assertExportLog(engine, sqlExecutionContext, """
                            phase\tstatus\tmessage
                            stream_sending_data\tstarted\t
                            stream_sending_data\tfinished\t
                            success\tfinished\t
                            """);
                });
    }

    @Test
    public void testExportPendingBeforeFirstWriteDoesNotDuplicateStartedLog() throws Exception {
        // Suspending on QueryPendingException inside drainHybridFrames (e.g. async I/O wait)
        // before any socket send leaves exporter.onResume() false on resume. HTTPSerialParquetExporter
        // must still emit exactly one stream_sending_data | started row in sys.copy_export_log.
        final AtomicInteger pendingCount = new AtomicInteger();
        new HttpQueryTestBuilder()
                .withTempFolder(root)
                .withWorkerCount(1)
                .withHttpServerConfigBuilder(new HttpServerConfigurationBuilder())
                .withTelemetry(false)
                .withCopyExportRoot(root + "/export")
                .withCopyInputRoot(root + "/export")
                .run((engine, sqlExecutionContext) -> {
                    engine.execute("""
                            CREATE TABLE pend AS (
                                SELECT x, timestamp_sequence(0, 1_000_000) ts FROM long_sequence(5_000)
                            ) TIMESTAMP(ts) PARTITION BY DAY""", sqlExecutionContext);
                    engine.getBatchTestHooks().setPendingInjection((pipeline, sink, stage) -> {
                        if (stage != BatchTestHooks.OPEN_STEP && pendingCount.incrementAndGet() <= 3) {
                            sink.accept(new TaskWait() {
                                @Override
                                public void arm(Runnable wake) {
                                    wake.run();
                                }

                                @Override
                                public void close() {
                                }

                                @Override
                                public int getReason() {
                                    return FiberWaitCoordinator.REASON_PROGRESS;
                                }
                            });
                            throw QueryPendingException.INSTANCE;
                        }
                    });
                    final String firstExportId;
                    try (TestHttpClient httpClient = new TestHttpClient(); DirectUtf8Sink sink = new DirectUtf8Sink(16_384)) {
                        httpClient.setKeepConnection(true);
                        exportParquet(httpClient, sink, "SELECT /*+ query_engine(batch) */ x, ts FROM pend");
                        assertParquetMatchesQuery(engine, sqlExecutionContext, sink, "SELECT x, ts FROM pend", "pend_resumed.parquet", "ts");
                        Assert.assertTrue("expected QueryPendingException suspensions during export", pendingCount.get() >= 3);
                        firstExportId = lastExportLogId(engine, sqlExecutionContext);
                        assertExportLog(engine, sqlExecutionContext, """
                                phase\tstatus\tmessage
                                stream_sending_data\tstarted\t
                                stream_sending_data\tfinished\t
                                success\tfinished\t
                                """);

                        // Reuse the same keep-alive HTTP connection (and HTTPSerialParquetExporter after
                        // clearExportResources()) to verify isStreamStarted resets cleanly for a second export.
                        pendingCount.set(0);
                        exportParquet(httpClient, sink, "SELECT /*+ query_engine(batch) */ x, ts FROM pend");
                        assertParquetMatchesQuery(engine, sqlExecutionContext, sink, "SELECT x, ts FROM pend", "pend_resumed_2.parquet", "ts");
                        Assert.assertTrue("expected QueryPendingException suspensions during second export", pendingCount.get() >= 3);
                        final String secondExportId = lastExportLogId(engine, sqlExecutionContext);
                        Assert.assertNotEquals("expected distinct export id for reused connection", firstExportId, secondExportId);
                        assertExportLog(engine, sqlExecutionContext, """
                                phase\tstatus\tmessage
                                stream_sending_data\tstarted\t
                                stream_sending_data\tfinished\t
                                success\tfinished\t
                                """);
                    } finally {
                        engine.getBatchTestHooks().setPendingInjection(null);
                    }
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
    public void testExportNullColumn() throws Exception {
        // A bare NULL has no column type; /exp writes it as a STRING column of NULLs, the type
        // /exec reports for it, in every export mode. So does a CASE whose branches are all NULL,
        // whose function, unlike the bare NULL's constant, implements no getter.
        getExportTester()
                .run((engine, sqlExecutionContext) -> {
                    engine.execute("""
                            CREATE TABLE tn AS (
                                SELECT x, ('s' || x)::SYMBOL sym, rnd_bin(4, 8, 0) b, timestamp_sequence(0, 1_000_000) ts FROM long_sequence(5)
                            ) TIMESTAMP(ts) PARTITION BY DAY""", sqlExecutionContext);
                    assertNullColumnExport(engine, sqlExecutionContext, "SELECT sym, NULL n, x, ts FROM tn", ParquetExportMode.PAGE_FRAME_BACKED, ParquetExportMode.BATCH_COLUMNS, "null_hybrid", "ts");
                    assertNullColumnExport(engine, sqlExecutionContext, "SELECT tn.sym, NULL n, tn.x FROM tn CROSS JOIN long_sequence(1)", ParquetExportMode.CURSOR_BASED, ParquetExportMode.BATCH_COLUMNS, "null_cursor", null);
                    // A sort that copies the rows of a join keeps no bytes for the NULL column.
                    assertNullColumnExport(
                            engine,
                            sqlExecutionContext,
                            "SELECT n, sym, x FROM (SELECT NULL n, tn.sym, tn.x FROM tn CROSS JOIN long_sequence(1)) ORDER BY x DESC",
                            ParquetExportMode.CURSOR_BASED,
                            ParquetExportMode.BATCH_COLUMNS,
                            "null_sorted",
                            null
                    );
                    // A BINARY column of a row-wise export goes through a temp table.
                    assertNullColumnExport(engine, sqlExecutionContext, "SELECT tn.b, NULL n, tn.x FROM tn CROSS JOIN long_sequence(1)", ParquetExportMode.TEMP_TABLE, ParquetExportMode.TEMP_TABLE, "null_temp_table", null);

                    assertNullColumnExport(
                            engine,
                            sqlExecutionContext,
                            "SELECT tn.sym, CASE WHEN tn.x > 0 THEN NULL END n, tn.x FROM tn CROSS JOIN long_sequence(1)",
                            ParquetExportMode.CURSOR_BASED,
                            ParquetExportMode.BATCH_COLUMNS,
                            "null_case_cursor",
                            null
                    );
                    assertNullColumnExport(
                            engine,
                            sqlExecutionContext,
                            "SELECT tn.b, CASE WHEN tn.x > 0 THEN NULL END n, tn.x FROM tn CROSS JOIN long_sequence(1)",
                            ParquetExportMode.TEMP_TABLE,
                            ParquetExportMode.TEMP_TABLE,
                            "null_case_temp_table",
                            null
                    );
                    assertNullColumnExport(
                            engine,
                            sqlExecutionContext,
                            "SELECT sym, CASE WHEN x > 0 THEN NULL END n, x, ts FROM tn",
                            ParquetExportMode.PAGE_FRAME_BACKED,
                            ParquetExportMode.BATCH_COLUMNS,
                            "null_case_hybrid",
                            "ts"
                    );
                });
    }

    @Test
    public void testExportParquetFuzz() throws Exception {
        // Page frames of at most 100 rows.
        getExportTester()
                .run(newExportConfiguration(100, () -> 0), (HttpQueryTestBuilder.HttpClientCode) (engine, sqlExecutionContext) -> {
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

                            // An export of computed columns over a scan, or of a join, holds each frame it reads
                            // until it writes the row group the frame's last rows land in, and the random send
                            // fragmentation makes the server wait for the client inside those writes. The table
                            // has four hourly partitions of 300 rows, the first and third in Parquet.
                            engine.execute("""
                                    CREATE TABLE hy AS (
                                        SELECT rnd_int() a, rnd_double() d, rpad(x::VARCHAR, 12, 'v') v, timestamp_sequence(0, 12_000_000) ts
                                        FROM long_sequence(1_200)
                                    ) TIMESTAMP(ts) PARTITION BY HOUR""");
                            engine.execute("ALTER TABLE hy CONVERT PARTITION TO PARQUET LIST '1970-01-01T00', '1970-01-01T02'");
                            assertQuery("SELECT name, numRows, isParquet FROM table_partitions('hy')")
                                    .withEngine(engine)
                                    .withContext(sqlExecutionContext)
                                    .noLeakCheck()
                                    .noRandomAccess()
                                    .expectSize()
                                    .returns("""
                                            name\tnumRows\tisParquet
                                            1970-01-01T00\t300\ttrue
                                            1970-01-01T01\t300\tfalse
                                            1970-01-01T02\t300\ttrue
                                            1970-01-01T03\t300\tfalse
                                            """);
                            final String[] hybridQueries = {
                                    "SELECT a * 2 a2, v, ts FROM hy",
                                    "SELECT ts, d + 1 d1, v || 'x' vx FROM hy WHERE ts BETWEEN '1970-01-01T00:40' AND '1970-01-01T02:20'",
                                    "SELECT hy.a, hy.v, hy.ts FROM hy CROSS JOIN long_sequence(1)"
                            };
                            assertExportMode(engine, sqlExecutionContext, hybridQueries[0], ParquetExportMode.PAGE_FRAME_BACKED, ParquetExportMode.BATCH_COLUMNS);
                            assertExportMode(engine, sqlExecutionContext, hybridQueries[1], ParquetExportMode.PAGE_FRAME_BACKED, ParquetExportMode.BATCH_COLUMNS);
                            assertExportMode(engine, sqlExecutionContext, hybridQueries[2], ParquetExportMode.CURSOR_BASED, ParquetExportMode.BATCH_COLUMNS);
                            assertParquetExportDataCorrectness(engine, sqlExecutionContext, hybridQueries, 30, 500);
                        }
                );
    }

    @Test
    public void testExportReadParquetPartialFieldIds() throws Exception {
        // DuckDB wrote BIGINT b, without a field id, at position 0 and INT a, of field id 0, at position 1. The
        // export reads each column of a read_parquet() file from the file column of its name; DuckDB reads
        // b = 0, 10, ..., 90 and a = 0, 1, ..., 9.
        getExportTesterPageFrame()
                .run((engine, sqlExecutionContext) -> {
                    final java.nio.file.Path copyRoot = java.nio.file.Paths.get(root, "export");
                    java.nio.file.Files.createDirectories(copyRoot);
                    java.nio.file.Files.copy(
                            java.nio.file.Paths.get(TestUtils.getTestResourcePath("/sqllogictest/data/parquet-testing/partial_field_ids_widths.parquet")),
                            copyRoot.resolve("partial_field_ids_widths.parquet"),
                            java.nio.file.StandardCopyOption.REPLACE_EXISTING
                    );
                    final String rows = """
                            b\ta
                            0\t0
                            10\t1
                            20\t2
                            30\t3
                            40\t4
                            50\t5
                            60\t6
                            70\t7
                            80\t8
                            90\t9
                            """;
                    final String[] queries = {
                            "SELECT * FROM read_parquet('partial_field_ids_widths.parquet')",
                            "SELECT b, a FROM read_parquet('partial_field_ids_widths.parquet')"
                    };
                    for (int i = 0; i < queries.length; i++) {
                        final String query = queries[i];
                        assertExportMode(engine, sqlExecutionContext, query, ParquetExportMode.DIRECT_PAGE_FRAME, ParquetExportMode.BATCH_COLUMNS);
                        try (TestHttpClient httpClient = new TestHttpClient(); DirectUtf8Sink sink = new DirectUtf8Sink(16_384)) {
                            // Row groups of 4 rows split the file's single row group.
                            Assert.assertEquals(query, "200", requestParquetExport(httpClient, sink, query, 4));
                            awaitEndedRequests(httpClient);
                            final String fileName = "partial_field_ids_" + i + ".parquet";
                            writeExportFile(engine, sink, fileName);
                            assertQuery("SELECT * FROM read_parquet('" + fileName + "')")
                                    .withEngine(engine)
                                    .withContext(sqlExecutionContext)
                                    .noLeakCheck()
                                    .expectSize()
                                    .returns(rows);
                        }
                        assertExportLog(engine, sqlExecutionContext, """
                                phase\tstatus\tmessage
                                stream_sending_data\tstarted\t
                                stream_sending_data\tfinished\t
                                success\tfinished\t
                                """);
                    }
                });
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
                    testHttpClient.assertGetParquet("/exp", 955, params, "test_table");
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
                    testHttpClient.assertGetParquet("/exp", 1304, "select * from basic_parquet_test where ts < now()");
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
                    testHttpClient.assertGetParquet("/exp", 661, params, "select x, ts from test_table");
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
                    // test_table has no designated timestamp, so ts is exported as optional (nullable)
                    // rather than required (PLAIN with definition levels instead of DELTA_BINARY_PACKED).
                    testHttpClient.assertGetParquet("/exp", 658, params, "select * from test_table order by ts desc");
                    testHttpClient.assertGetParquet("/exp", 645, params, "select * from test_table order by ts desc limit 2");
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
    public void testHybridExportToSlowClientReleasesWrittenFrames() throws Exception {
        Overrides.assumeLegacyEngine("tests legacy PAGE_FRAME_BACKED and CURSOR_BASED HybridColumnMaterializer partition/frame release");
        // An export of computed columns or of a join holds each frame it reads until it writes the row
        // group the frame's last rows land in: the computed-column buffers, the decoded Parquet row group
        // and the partition of the frame. When the client reads slower than the server writes, the server
        // waits inside the write of a row group and resumes the export once the client has read it. The
        // resumed export releases what that row group finished with, as an export that never waits does,
        // so it holds the frames whose rows wait for the next output row group plus the frame it reads,
        // however many row groups it writes.
        // The forced send fragmentation makes every row group wait: a chunk over 512 bytes waits, and a
        // row group of these tables takes about 10 KB.
        final AtomicLong queryMemoryLimit = new AtomicLong();
        final SlowClientNetworkFacade nf = new SlowClientNetworkFacade();
        new HttpQueryTestBuilder()
                .withTempFolder(root)
                .withWorkerCount(1)
                .withHttpServerConfigBuilder(new HttpServerConfigurationBuilder().withNetwork(nf))
                .withTelemetry(false)
                .withForceSendFragmentationChunkSize(512)
                .withSendBufferSize(2048)
                .withCopyExportRoot(root + "/export")
                .withCopyInputRoot(root + "/export")
                .run(newExportConfiguration(1000, queryMemoryLimit::get), (engine, sqlExecutionContext) -> {
                    // A 1000-row frame of these tables takes 1000 * (4 + 16 + 200 + 8) = 228_000 bytes in the
                    // native layout (INT, VARCHAR aux and data, TIMESTAMP), mapped or decoded. th has 32
                    // hourly partitions of 1000 rows.
                    engine.execute("CREATE TABLE th (a INT, s VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY HOUR", sqlExecutionContext);
                    engine.execute("INSERT INTO th SELECT x::INT, rpad(x::VARCHAR, 200, 'v'), timestamp_sequence('2024-01-01', 3_600_000) FROM long_sequence(32_000)", sqlExecutionContext);
                    // tp has the same rows in a day partition converted to 32 Parquet row groups of 1000
                    // rows, then a native partition.
                    engine.execute("CREATE TABLE tp (a INT, s VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY", sqlExecutionContext);
                    engine.execute("INSERT INTO tp SELECT x::INT, rpad(x::VARCHAR, 200, 'v'), timestamp_sequence('2024-01-01', 2_000_000) FROM long_sequence(32_000)", sqlExecutionContext);
                    engine.execute("INSERT INTO tp VALUES (0, 'z', '2024-01-02T00:00:00.000000Z')", sqlExecutionContext);
                    engine.execute("ALTER TABLE tp CONVERT PARTITION TO PARQUET LIST '2024-01-01'", sqlExecutionContext);

                    // A computed column takes a 1 MiB buffer a frame. In row groups of 1000 rows, each
                    // frame's write writes all of its rows, so the next frame reuses its buffer: the export
                    // holds 1 MiB. It maps the partition it reads and at most one before it, 456_000 bytes.
                    // This export is the first read of th, so no pooled reader maps its partitions yet.
                    Assert.assertEquals(
                            0,
                            assertSlowClientExport(
                                    engine,
                                    sqlExecutionContext,
                                    nf,
                                    queryMemoryLimit,
                                    0,
                                    "SELECT a * 2 a2, s, ts FROM th",
                                    ParquetExportMode.PAGE_FRAME_BACKED,
                                    1000,
                                    "slow_native"
                            )
                    );
                    Assert.assertTrue("exporter memory grew by " + nf.getExporterMemoryGrowth(), nf.getExporterMemoryGrowth() < 3L * Numbers.SIZE_1MB / 2);
                    Assert.assertTrue("mapped partitions grew by " + nf.getReaderMemoryGrowth(), nf.getReaderMemoryGrowth() < 2L * Numbers.SIZE_1MB);

                    // A row-wise export materializes every column into 1 MiB buffers, four a batch (a2, s
                    // data and aux, ts). A batch of ROW_GROUP_SIZE rows is a row group, whose write writes
                    // all of its rows, so the next batch reuses its buffers: the export holds 4 MiB.
                    Assert.assertEquals(
                            0,
                            assertSlowClientExport(
                                    engine,
                                    sqlExecutionContext,
                                    nf,
                                    queryMemoryLimit,
                                    0,
                                    "SELECT th.a * 2 a2, th.s, th.ts FROM th CROSS JOIN long_sequence(1)",
                                    ParquetExportMode.CURSOR_BASED,
                                    1000,
                                    "slow_cursor"
                            )
                    );
                    Assert.assertTrue("exporter memory grew by " + nf.getExporterMemoryGrowth(), nf.getExporterMemoryGrowth() < 6L * Numbers.SIZE_1MB);

                    // A computed VARCHAR of at most 9 bytes takes no bytes in its data buffer, only a 1 MiB aux buffer
                    // a frame. In row groups of 1500 rows, the export holds the buffers of the frame it reads and of at
                    // most one frame before it, whose rows the writer still holds.
                    Assert.assertEquals(
                            0,
                            assertSlowClientExport(
                                    engine,
                                    sqlExecutionContext,
                                    nf,
                                    queryMemoryLimit,
                                    0,
                                    "SELECT left(s, 6) s6, ts FROM th",
                                    ParquetExportMode.PAGE_FRAME_BACKED,
                                    1500,
                                    "slow_short_native"
                            )
                    );
                    Assert.assertTrue("exporter memory grew by " + nf.getExporterMemoryGrowth(), nf.getExporterMemoryGrowth() < 8L * Numbers.SIZE_1MB);

                    // The decoded row groups count against the query memory limit. 2 MiB holds the decoded
                    // frames whose rows wait for the next output row group plus the frame the export reads,
                    // not the 32 of the partition. The export frees the decoded rows of a buffer it releases
                    // and keeps the buffer in a pool that the next frame takes it from, so it allocates as
                    // many decode buffers as it holds at most: the frames whose rows the writer still holds,
                    // and the frame it reads. In row groups of 1000 rows, each frame's write writes all of its
                    // rows, so the next frame decodes into its buffer.
                    final long exportMemoryLimit = 2L * Numbers.SIZE_1MB;
                    final String parquetQuery = "SELECT a * 2 a2, s, ts FROM tp";
                    Assert.assertEquals(
                            1,
                            assertSlowClientExport(engine, sqlExecutionContext, nf, queryMemoryLimit, exportMemoryLimit, parquetQuery, ParquetExportMode.PAGE_FRAME_BACKED, 1000, "slow_parquet")
                    );
                    // An output row group spans three frames: the export holds the two whose rows wait and the
                    // one it reads.
                    Assert.assertEquals(
                            3,
                            assertSlowClientExport(engine, sqlExecutionContext, nf, queryMemoryLimit, exportMemoryLimit, parquetQuery, ParquetExportMode.PAGE_FRAME_BACKED, 3000, "slow_parquet_3000")
                    );
                    // Row groups that end inside a frame leave rows of the frame in the writer.
                    Assert.assertEquals(
                            2,
                            assertSlowClientExport(engine, sqlExecutionContext, nf, queryMemoryLimit, exportMemoryLimit, parquetQuery, ParquetExportMode.PAGE_FRAME_BACKED, 400, "slow_parquet_400")
                    );
                    Assert.assertEquals(
                            2,
                            assertSlowClientExport(engine, sqlExecutionContext, nf, queryMemoryLimit, exportMemoryLimit, parquetQuery, ParquetExportMode.PAGE_FRAME_BACKED, 1500, "slow_parquet_1500")
                    );
                    // The same with a computed VARCHAR of at most 9 bytes, whose values take a 1 MiB aux buffer for
                    // each of the two frames.
                    Assert.assertEquals(
                            2,
                            assertSlowClientExport(
                                    engine,
                                    sqlExecutionContext,
                                    nf,
                                    queryMemoryLimit,
                                    exportMemoryLimit,
                                    "SELECT left(s, 6) s6, ts FROM tp",
                                    ParquetExportMode.PAGE_FRAME_BACKED,
                                    1500,
                                    "slow_short_parquet"
                            )
                    );
                    Assert.assertTrue("exporter memory grew by " + nf.getExporterMemoryGrowth(), nf.getExporterMemoryGrowth() < 8L * Numbers.SIZE_1MB);
                    // One row from each of three row groups, in row groups of one row: such a row group of
                    // these two columns takes less than 512 bytes, so its write does not wait. Each frame's
                    // write writes its row, so the next frame decodes into its buffer.
                    Assert.assertEquals(
                            1,
                            assertSlowClientExport(
                                    engine,
                                    sqlExecutionContext,
                                    nf,
                                    queryMemoryLimit,
                                    exportMemoryLimit,
                                    "SELECT a * 2 a2, ts FROM tp WHERE ts IN ('2024-01-01T00:00:00.000000Z', '2024-01-01T00:33:20.000000Z', '2024-01-01T01:06:40.000000Z')",
                                    ParquetExportMode.PAGE_FRAME_BACKED,
                                    1,
                                    "fast_parquet_1"
                            )
                    );
                    // read_parquet() of the file of 1000-row row groups.
                    Assert.assertEquals(
                            1,
                            assertSlowClientExport(
                                    engine,
                                    sqlExecutionContext,
                                    nf,
                                    queryMemoryLimit,
                                    exportMemoryLimit,
                                    "SELECT a2 * 2 a4, s, ts FROM read_parquet('slow_parquet.parquet')",
                                    ParquetExportMode.PAGE_FRAME_BACKED,
                                    1000,
                                    "slow_read_parquet"
                            )
                    );

                    // 800 KiB holds the three decoded frames the export holds in row groups of 3000 rows.
                    Assert.assertEquals(
                            3,
                            assertSlowClientExport(
                                    engine,
                                    sqlExecutionContext,
                                    nf,
                                    queryMemoryLimit,
                                    800 * 1024L,
                                    parquetQuery,
                                    ParquetExportMode.PAGE_FRAME_BACKED,
                                    3000,
                                    "slow_parquet_3000_limited"
                            )
                    );

                    // tv has 10 days of hourly Parquet partitions of one row group each: hours 0 and 1 of a day
                    // hold 990 rows, the other hours 10. In row groups of 10_000 rows, the export holds at most
                    // 11_000 decoded rows, whatever frames their buffers decoded before: the limit of an output
                    // row group plus two of the largest frames, (10_000 + 2 * 990) * 228 = 2_731_440 bytes, holds
                    // it. It allocates as many decode buffers as it holds frames at most, 120.
                    engine.execute("CREATE TABLE tv (a INT, s VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY HOUR", sqlExecutionContext);
                    // 1000 slots an hour, 3.6 seconds apart: hours 0 and 1 of a day keep 990 of them, the other
                    // hours 10.
                    engine.execute(
                            """
                                    INSERT INTO tv SELECT x::INT, rpad(x::VARCHAR, 200, 'v'), '2024-01-01'::TIMESTAMP + (x - 1) * 3_600_000
                                    FROM long_sequence(240_000)
                                    WHERE (x - 1) % 1000 < CASE WHEN (x - 1) / 1000 % 24 < 2 THEN 990 ELSE 10 END""",
                            sqlExecutionContext
                    );
                    engine.execute("INSERT INTO tv VALUES (0, 'z', '2024-01-11T01:00:00.000000Z')", sqlExecutionContext);
                    engine.execute("ALTER TABLE tv CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-11'", sqlExecutionContext);
                    Assert.assertEquals(
                            120,
                            assertSlowClientExport(
                                    engine,
                                    sqlExecutionContext,
                                    nf,
                                    queryMemoryLimit,
                                    (10_000 + 2 * 990) * 228L,
                                    "SELECT a * 2 a2, s, ts FROM tv",
                                    ParquetExportMode.PAGE_FRAME_BACKED,
                                    10_000,
                                    "slow_parquet_varying"
                            )
                    );

                    // tw has three times an hourly Parquet partition of 1000 rows, then ten of 100 rows. In row
                    // groups of 1000 rows, the write of a 1000-row frame writes all of its rows, and the ten
                    // 100-row frames after it wait in the writer until the write of the tenth flushes them. The
                    // next frame takes the buffer of a written frame without the rows it decoded: the export
                    // holds at most 1000 decoded rows, 228_000 bytes, which 320 KiB holds, and allocates ten
                    // decode buffers.
                    engine.execute("CREATE TABLE tw (a INT, s VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY HOUR", sqlExecutionContext);
                    // 1000 slots an hour, 3.6 seconds apart: hours 0, 11 and 22 keep all of them, the other hours
                    // 100.
                    engine.execute(
                            """
                                    INSERT INTO tw SELECT x::INT, rpad(x::VARCHAR, 200, 'v'), '2024-01-01'::TIMESTAMP + (x - 1) * 3_600_000
                                    FROM long_sequence(33_000)
                                    WHERE (x - 1) / 1000 % 11 = 0 OR (x - 1) % 1000 < 100""",
                            sqlExecutionContext
                    );
                    engine.execute("INSERT INTO tw VALUES (0, 'z', '2024-01-02T10:00:00.000000Z')", sqlExecutionContext);
                    engine.execute("ALTER TABLE tw CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-02T09:00'", sqlExecutionContext);
                    Assert.assertEquals(
                            10,
                            assertSlowClientExport(
                                    engine,
                                    sqlExecutionContext,
                                    nf,
                                    queryMemoryLimit,
                                    320 * 1024L,
                                    "SELECT a * 2 a2, s, ts FROM tw",
                                    ParquetExportMode.PAGE_FRAME_BACKED,
                                    1000,
                                    "slow_parquet_written"
                            )
                    );

                    // 600 KiB holds two decoded frames, not three: the export fails when it decodes the third
                    // frame, row group 2 of the partition, while the writer still holds the rows of the first
                    // two. It has sent no row group yet, so the server answers with the error.
                    assertExportMode(engine, sqlExecutionContext, parquetQuery, ParquetExportMode.PAGE_FRAME_BACKED, ParquetExportMode.BATCH_COLUMNS);
                    queryMemoryLimit.set(600 * 1024L);
                    try {
                        nf.startRecording(0);
                        try (TestHttpClient httpClient = new TestHttpClient(); DirectUtf8Sink sink = new DirectUtf8Sink(16_384)) {
                            Assert.assertEquals("400", requestParquetExport(httpClient, sink, parquetQuery, 3000));
                            TestUtils.assertContains(sink.toString(), "in row group 2: query memory limit exceeded");
                        }
                        assertEventually(() -> Assert.assertEquals(-1, engine.getCopyExportContext().getActiveExportId()));
                        try (TestHttpClient httpClient = new TestHttpClient()) {
                            awaitEndedRequests(httpClient);
                        }
                    } finally {
                        queryMemoryLimit.set(0);
                    }
                    assertQuery("SELECT phase, status, message ~ 'in row group 2: query memory limit exceeded' is_row_group_2 FROM sys.copy_export_log LIMIT -2")
                            .withEngine(engine)
                            .withContext(sqlExecutionContext)
                            .noLeakCheck()
                            .expectSize()
                            .returns("""
                                    phase\tstatus\tis_row_group_2
                                    stream_sending_data\tstarted\tfalse
                                    stream_sending_data\tfailed\ttrue
                                    """);

                    // The client goes away after the export has resumed and released frames several times:
                    // a row group takes about 24 sends.
                    assertExportMode(engine, sqlExecutionContext, parquetQuery, ParquetExportMode.PAGE_FRAME_BACKED, ParquetExportMode.BATCH_COLUMNS);
                    nf.startRecording(200);
                    try (TestHttpClient httpClient = new TestHttpClient(); DirectUtf8Sink sink = new DirectUtf8Sink(16_384)) {
                        requestParquetExport(httpClient, sink, parquetQuery, 1000);
                        Assert.fail("the server must drop the connection");
                    } catch (HttpClientException e) {
                        TestUtils.assertContains(e.getMessage(), "peer disconnect");
                    }
                    Assert.assertEquals(200, nf.getSendCount());
                    assertEventually(() -> Assert.assertEquals(-1, engine.getCopyExportContext().getActiveExportId()));
                    try (TestHttpClient httpClient = new TestHttpClient()) {
                        awaitEndedRequests(httpClient);
                    }
                    assertExportLog(engine, sqlExecutionContext, """
                            phase\tstatus\tmessage
                            stream_sending_data\tstarted\t
                            stream_sending_data\tcancelled\t
                            """);

                    // One row: the write of the footer, which also writes the row, waits. No row: nothing
                    // waits.
                    Assert.assertEquals(
                            1,
                            assertSlowClientExport(
                                    engine,
                                    sqlExecutionContext,
                                    nf,
                                    queryMemoryLimit,
                                    0,
                                    "SELECT a * 2 a2, s, ts FROM tp WHERE ts = '2024-01-01T00:00:00.000000Z'",
                                    ParquetExportMode.PAGE_FRAME_BACKED,
                                    1000,
                                    "slow_one_row"
                            )
                    );
                    Assert.assertEquals(
                            0,
                            assertSlowClientExport(
                                    engine,
                                    sqlExecutionContext,
                                    nf,
                                    queryMemoryLimit,
                                    0,
                                    "SELECT a * 2 a2, s, ts FROM tp WHERE ts IN '2099'",
                                    ParquetExportMode.PAGE_FRAME_BACKED,
                                    1000,
                                    "slow_no_row"
                            )
                    );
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
                                        client.assertGetParquet("/exp", 1739, params, null);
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
                    testHttpClient.assertGetParquet("/exp", 1_197, params, "test_table");
                    params.put("row_group_size", "1000");
                    testHttpClient.assertGetParquet("/exp", 7_779, params, "test_table");
                    params.put("row_group_size", "500");
                    testHttpClient.assertGetParquet("/exp", 15_260, params, "test_table");
                    params.put("row_group_size", "999");
                    testHttpClient.assertGetParquet("/exp", 8_685, params, "test_table");
                    params.put("row_group_size", "201");
                    testHttpClient.assertGetParquet("/exp", 37_990, params, "test_table");
                    params.put("row_group_size", "2001");
                    testHttpClient.assertGetParquet("/exp", 4_221, params, "test_table");
                    params.put("row_group_size", "10000");
                    testHttpClient.assertGetParquet("/exp", 1_197, params, "test_table");
                    // Each round re-exports the full 10k-row table over the forced byte-level HTTP
                    // fragmentation from getExportTester(), slow on Mac/Windows. The assertGetParquet
                    // calls above already cover every row_group_size, so fewer rounds suffice.
                    assertParquetExportDataCorrectness(engine, sqlExecutionContext, new String[]{"test_table"}, Os.isLinux() ? 10 : 3, 10091);
                });
    }

    @Test
    public void testParquetExportAndQueryKeepTheirOwnPlansInSelectCache() throws Exception {
        // the select cache keys the plan of a Parquet export, which maps the page frames of its scan, apart from the
        // plan of a query of the same text, which reads the column files explicitly: whichever of them compiles first,
        // each request reads through a plan of its own, which the next request of its kind reuses
        final Set<Long> columnFds = ConcurrentHashMap.newKeySet();
        final AtomicInteger columnReads = new AtomicInteger();
        final FilesFacade ff = new TestFilesFacadeImpl() {
            @Override
            public boolean close(long fd) {
                columnFds.remove(fd);
                return super.close(fd);
            }

            @Override
            public long openRO(LPSZ name) {
                return track(super.openRO(name), name);
            }

            @Override
            public long openRODirect(LPSZ name) {
                return track(super.openRODirect(name), name);
            }

            @Override
            public long openRONoCache(LPSZ name) {
                return track(super.openRONoCache(name), name);
            }

            @Override
            public long read(long fd, long buf, long size, long offset) {
                if (columnFds.contains(fd)) {
                    columnReads.incrementAndGet();
                }
                return super.read(fd, buf, size, offset);
            }

            private long track(long fd, LPSZ name) {
                if (Utf8s.containsAscii(name, "stored_bin") && (Utf8s.endsWithAscii(name, ".d") || Utf8s.endsWithAscii(name, ".i"))) {
                    columnFds.add(fd);
                }
                return fd;
            }
        };
        final AtomicInteger generations = new AtomicInteger();
        getExportTester()
                .withQueryEngine(QueryEngine.BATCH)
                .withBatchReadMode(ScanReadMode.IO)
                .withFilesFacade(ff)
                .run((engine, sqlExecutionContext) -> {
                    engine.execute(
                            "CREATE TABLE stored_bin AS (SELECT x, rnd_bin(1, 8, 2) sb, timestamp_sequence(0, 1_000_000L) ts FROM long_sequence(5)) TIMESTAMP(ts) PARTITION BY DAY",
                            sqlExecutionContext
                    );
                    engine.getBatchTestHooks().setCompileObserver(new BatchTestHooks.CompileObserver() {
                        @Override
                        public void onGenerate() {
                            generations.incrementAndGet();
                        }
                    });
                    try (
                            TestHttpClient httpClient = new TestHttpClient();
                            var sink = new DirectUtf8Sink(16_384)
                    ) {
                        httpClient.setKeepConnection(true);
                        // the export first, then the query
                        final String exportFirst = "SELECT x, sb FROM stored_bin";
                        exportParquet(httpClient, sink, exportFirst);
                        assertTempTablesPopulated(engine, sqlExecutionContext, 0);
                        for (int i = 0; i < 2; i++) {
                            generations.set(0);
                            columnReads.set(0);
                            httpClient.toSink("/exec", exportFirst, new Utf8StringSink());
                            // the first query compiles a plan of its own, the second reuses it, and both read explicitly
                            Assert.assertEquals(i == 0 ? 1 : 0, generations.get());
                            Assert.assertTrue("query " + i + " reads the column files", columnReads.get() > 0);
                        }
                        // the query first, then the export, whose own plan streams the stored BINARY from its frames
                        final String queryFirst = "SELECT sb, x FROM stored_bin";
                        httpClient.toSink("/exec", queryFirst, new Utf8StringSink());
                        for (int i = 0; i < 2; i++) {
                            exportParquet(httpClient, sink, queryFirst);
                            assertTempTablesPopulated(engine, sqlExecutionContext, 0);
                            assertParquetMatchesQuery(engine, sqlExecutionContext, sink, queryFirst, "query_first" + i + ".parquet", null);
                        }
                    } finally {
                        engine.getBatchTestHooks().setCompileObserver(null);
                    }
                });
    }

    @Test
    public void testOnParquetPartitionColumnSubsetsAndComputedColumns() throws Exception {
        // A Parquet partition keeps the columns its table had at the conversion, in their order
        // then. The zero-copy export modes read each exported column from the file column that
        // holds it, whatever the projection, its order, or the columns dropped and added since.
        getExportTesterPageFrame()
                .run((engine, sqlExecutionContext) -> {
                    engine.execute("CREATE TABLE pp (x INT, d DOUBLE, s SYMBOL, v VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
                    engine.execute("""
                            INSERT INTO pp SELECT x::INT, x / 4.0, 's' || (x % 7), 'value_' || x, timestamp_sequence('2020-01-01', 60_000_000)
                            FROM long_sequence(7_200)""");
                    drainWalQueue(engine);
                    engine.execute("ALTER TABLE pp CONVERT PARTITION TO PARQUET LIST '2020-01-01', '2020-01-02', '2020-01-04'");
                    drainWalQueue(engine);
                    engine.execute("ALTER TABLE pp DROP COLUMN d");
                    drainWalQueue(engine);
                    engine.execute("ALTER TABLE pp ADD COLUMN y INT");
                    drainWalQueue(engine);
                    engine.execute("""
                            INSERT INTO pp SELECT x::INT, 's1', 'added_' || x, timestamp_sequence('2020-01-05T12:00', 60_000_000), x::INT
                            FROM long_sequence(100)""");
                    drainWalQueue(engine);

                    final String[] directQueries = {
                            "SELECT v, x, ts FROM pp",
                            "SELECT y, s FROM pp",
                            "SELECT * FROM pp"
                    };
                    for (String query : directQueries) {
                        assertExportMode(engine, sqlExecutionContext, query, ParquetExportMode.DIRECT_PAGE_FRAME, ParquetExportMode.BATCH_COLUMNS);
                        assertParquetExportDataCorrectness(engine, sqlExecutionContext, new String[]{query}, 2, 3000);
                    }
                    final String[] computedQueries = {
                            "SELECT x + 1 x1, v, s, ts FROM pp",
                            "SELECT concat(v, s) vs, y * 2 y2 FROM pp"
                    };
                    for (String query : computedQueries) {
                        assertExportMode(engine, sqlExecutionContext, query, ParquetExportMode.PAGE_FRAME_BACKED, ParquetExportMode.BATCH_COLUMNS);
                        assertParquetExportDataCorrectness(engine, sqlExecutionContext, new String[]{query}, 2, 3000);
                    }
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
                    assertExportMode(engine, sqlExecutionContext, query, ParquetExportMode.TEMP_TABLE, ParquetExportMode.TEMP_TABLE);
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
                    final int plainSize = sqlExecutionContext.getQueryEngine() == QueryEngine.BATCH ? 88_395 : 88_368;
                    testHttpClient.assertGetParquet("/exp", plainSize, params, "SELECT * FROM bloom_multi_test");
                    params.put("bloom_filter_columns", "id,name,value");
                    params.put("bloom_filter_fpp", "0.05");
                    testHttpClient.assertGetParquet("/exp", plainSize + 49_253, params, "SELECT * FROM bloom_multi_test");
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
                    final int plainSize = sqlExecutionContext.getQueryEngine() == QueryEngine.BATCH ? 41_787 : 41_760;
                    testHttpClient.assertGetParquet("/exp", plainSize, params, "SELECT * FROM bloom_single_test");
                    params.put("bloom_filter_columns", "id");
                    testHttpClient.assertGetParquet("/exp", plainSize + 16_419, params, "SELECT * FROM bloom_single_test");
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
                    testHttpClient.assertGetParquet("/exp", 15_378, params, "bloom_spaces_test");
                    params.put("bloom_filter_columns", "id ,name,value");
                    testHttpClient.assertGetParquet("/exp", 15_378, params, "bloom_spaces_test");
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
                    testHttpClient.assertGetParquet("/exp", 16_828, params, "SELECT * FROM bloom_fpp_valid_test");

                    params.put("bloom_filter_fpp", "0.1");
                    testHttpClient.assertGetParquet("/exp", 8_636, params, "SELECT * FROM bloom_fpp_valid_test");

                    params.put("bloom_filter_fpp", "0.99");
                    testHttpClient.assertGetParquet("/exp", 2_486, params, "SELECT * FROM bloom_fpp_valid_test");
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
                                    "\"error\":\"invalid compression codec[lzo], expected one of: uncompressed, snappy, gzip, brotli, zstd, lz4_raw, auto\"," +
                                    "\"position\":0}",
                            params,
                            null,
                            null
                    );

                    params.put("compression_codec", "lz4");
                    testHttpClient.assertGet(
                            "/exp",
                            "{\"query\":\"SELECT * FROM codec_zstd_test\"," +
                                    "\"error\":\"invalid compression codec[lz4], expected one of: uncompressed, snappy, gzip, brotli, zstd, lz4_raw, auto\"," +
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
    public void testParquetExportCompressionCodecAuto() throws Exception {
        getExportTester()
                .run((engine, sqlExecutionContext) -> {
                    engine.execute(
                            "CREATE TABLE codec_auto_test AS (" +
                                    "SELECT x, 'https://example.com/events/path/item_' || lpad(x::VARCHAR, 64, 'a') AS url, " +
                                    "100.0 + x * 0.01 AS val FROM long_sequence(1_000))",
                            sqlExecutionContext
                    );
                    final String query = "SELECT * FROM codec_auto_test";
                    try (DirectUtf8Sink sink = new DirectUtf8Sink(16_384)) {
                        HttpClient.Request reqAuto = testHttpClient.getHttpClient().newRequest("localhost", 9001);
                        reqAuto.GET().url("/exp")
                                .query("query", query)
                                .query("fmt", "parquet")
                                .query("compression_codec", "auto");
                        Assert.assertEquals("200", testHttpClient.reqToSink(reqAuto, sink, null, null, null, null));
                        final int autoSize = sink.size();
                        assertParquetMatchesQuery(engine, sqlExecutionContext, sink, query, "exp_auto.parquet", null);

                        sink.clear();
                        HttpClient.Request reqAutoL3 = testHttpClient.getHttpClient().newRequest("localhost", 9001);
                        reqAutoL3.GET().url("/exp")
                                .query("query", query)
                                .query("fmt", "parquet")
                                .query("compression_codec", "auto")
                                .query("compression_level", "3");
                        Assert.assertEquals("200", testHttpClient.reqToSink(reqAutoL3, sink, null, null, null, null));
                        assertParquetMatchesQuery(engine, sqlExecutionContext, sink, query, "exp_auto_l3.parquet", null);

                        sink.clear();
                        HttpClient.Request reqLz4 = testHttpClient.getHttpClient().newRequest("localhost", 9001);
                        reqLz4.GET().url("/exp")
                                .query("query", query)
                                .query("fmt", "parquet")
                                .query("compression_codec", "lz4_raw");
                        Assert.assertEquals("200", testHttpClient.reqToSink(reqLz4, sink, null, null, null, null));
                        final int lz4Size = sink.size();
                        Assert.assertTrue(
                                "AUTO (" + autoSize + "B) should compress wide VARCHAR smaller than LZ4_RAW (" + lz4Size + "B)",
                                autoSize < lz4Size
                        );
                    }

                    params.clear();
                    params.put("fmt", "parquet");
                    params.put("query", query);
                    params.put("compression_codec", "auto");
                    params.put("compression_level", "0");
                    String expectedError = "{\"query\":\"SELECT * FROM codec_auto_test\",\"error\":\"AUTO compression level must be between 1 and 22\",\"position\":0}";
                    testHttpClient.assertGet("/exp", expectedError, params, null, null);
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
                    // Single-shot ZSTD_compressCCtx pledges srcSize (setting Single_Segment_Flag
                    // and clamping windowLog), shrinking this 5-row Parquet export from 410B to 404B.
                    testHttpClient.assertGetParquet("/exp", 404, params, "SELECT * FROM codec_zstd_test");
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
                    // Single-shot ZSTD_compressCCtx pledges srcSize, matching level 15's 404B output.
                    testHttpClient.assertGetParquet("/exp", 404, params, "SELECT * FROM level_valid_test");

                    params.put("compression_codec", "zstd");
                    params.put("compression_level", "15");
                    // Single-shot ZSTD_compressCCtx with pledged srcSize shrinks level 15 from 404B to 396B.
                    testHttpClient.assertGetParquet("/exp", 396, params, "SELECT * FROM level_valid_test");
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
                        assertExportMode(engine, sqlExecutionContext, query, ParquetExportMode.CURSOR_BASED, ParquetExportMode.BATCH_COLUMNS);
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
    public void testParquetExportCutOffFreesDecodedFramesBeforeTrackerRelease() throws Exception {
        // A client that stops reading parks an export of computed columns while the export holds the decoded row
        // groups of a Parquet frame, charged to the memory tracker of its query. When the connection drops, the
        // server frees the parked export, and closing the export's cursor ends the query and returns the tracker
        // to a pool that queries, WAL apply and materialized view refresh share: the export must free the
        // decoded frames before that.
        final TrackerReleaseNetworkFacade nf = new TrackerReleaseNetworkFacade();
        new HttpQueryTestBuilder()
                .withTempFolder(root)
                .withWorkerCount(1)
                .withHttpServerConfigBuilder(new HttpServerConfigurationBuilder().withNetwork(nf))
                .withTelemetry(false)
                .withCopyExportRoot(root + "/export")
                .withCopyInputRoot(root + "/export")
                .run(newExportConfiguration(1000, () -> 0L), (engine, sqlExecutionContext) -> {
                    try {
                        createTableWithParquetPartition(engine, sqlExecutionContext);
                        final String query = "SELECT a * 2 a2, ts FROM tp";
                        assertExportMode(engine, sqlExecutionContext, query, ParquetExportMode.PAGE_FRAME_BACKED, ParquetExportMode.BATCH_COLUMNS);
                        nf.track(engine, query, true);
                        try (TestHttpClient httpClient = new TestHttpClient(); DirectUtf8Sink sink = new DirectUtf8Sink(16_384)) {
                            requestParquetExport(httpClient, sink, query, 1000);
                            Assert.fail("the server must drop the connection");
                        } catch (HttpClientException e) {
                            TestUtils.assertContains(e.getMessage(), "peer disconnect");
                        }
                        // The server frees the parked export when it drops the connection.
                        assertEventually(() -> Assert.assertEquals(-1, engine.getCopyExportContext().getActiveExportId()));
                        nf.awaitRelease();
                        nf.assertReleasedClean();
                        assertExportLog(engine, sqlExecutionContext, """
                                phase\tstatus\tmessage
                                stream_sending_data\tstarted\t
                                stream_sending_data\tcancelled\t
                                """);
                        try (TestHttpClient httpClient = new TestHttpClient()) {
                            awaitEndedRequests(httpClient);
                        }
                    } finally {
                        nf.stopTracking(engine);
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
                    testHttpClient.assertGetParquet("/exp", 3_981, params, "SELECT * FROM page_size_valid_test");
                    params.put("data_page_size", "2048");
                    testHttpClient.assertGetParquet("/exp", 2_264, params, "SELECT * FROM page_size_valid_test");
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
    public void testParquetExportFreesDecodedFramesBeforeTrackerCursor() throws Exception {
        // An export of computed columns decodes the row groups of Parquet frames into buffers charged to the
        // memory tracker of its query. Closing the export's cursor ends the query and returns the tracker to a
        // pool that queries, WAL apply and materialized view refresh share, and a tracker that comes back
        // holding memory fails the next of them to take it. The provider's release listener reads the tracker
        // as it goes back to its pool, before any other workload can take it.
        final AtomicLong queryMemoryLimit = new AtomicLong();
        final TrackerReleaseNetworkFacade nf = new TrackerReleaseNetworkFacade();
        new HttpQueryTestBuilder()
                .withTempFolder(root)
                .withWorkerCount(1)
                .withHttpServerConfigBuilder(new HttpServerConfigurationBuilder().withNetwork(nf))
                .withTelemetry(false)
                .withCopyExportRoot(root + "/export")
                .withCopyInputRoot(root + "/export")
                .run(newExportConfiguration(1000, queryMemoryLimit::get), (engine, sqlExecutionContext) -> {
                    try {
                        createTableWithParquetPartition(engine, sqlExecutionContext);

                        assertExportReleasesCleanTracker(engine, sqlExecutionContext, nf, "SELECT a * 2 a2, ts FROM tp", "clean_tracker");
                        assertExportReleasesCleanTracker(
                                engine,
                                sqlExecutionContext,
                                nf,
                                "SELECT a2 * 2 a4, ts FROM read_parquet('clean_tracker.parquet')",
                                "clean_tracker_read_parquet"
                        );

                        // A decoded 1000-row frame of a and ts takes 12_000 bytes. 20 KiB holds the first frame,
                        // not the second. In row groups of 400 rows, the first frame's write sends two row groups
                        // and leaves 200 of its rows in the writer, which still holds them when the export decodes
                        // the second frame: the export fails after the first frame has charged the tracker.
                        final String query = "SELECT a * 2 a2, ts FROM tp";
                        assertExportMode(engine, sqlExecutionContext, query, ParquetExportMode.PAGE_FRAME_BACKED, ParquetExportMode.BATCH_COLUMNS);
                        nf.track(engine, query, false);
                        queryMemoryLimit.set(20 * 1024L);
                        try (TestHttpClient httpClient = new TestHttpClient(); DirectUtf8Sink sink = new DirectUtf8Sink(16_384)) {
                            requestParquetExport(httpClient, sink, query, 400);
                            Assert.fail("the export must fail at the query memory limit");
                        } catch (HttpClientException e) {
                            // The response has started, so the server closes the connection instead of sending the
                            // failure as a response.
                            TestUtils.assertContains(e.getMessage(), "peer disconnect");
                        } finally {
                            queryMemoryLimit.set(0);
                        }
                        assertEventually(() -> Assert.assertEquals(-1, engine.getCopyExportContext().getActiveExportId()));
                        try (TestHttpClient httpClient = new TestHttpClient()) {
                            awaitEndedRequests(httpClient);
                        }
                        nf.assertReleasedClean();
                        assertQuery("SELECT phase, status, message ~ 'in row group 1: query memory limit exceeded' is_row_group_1 FROM sys.copy_export_log LIMIT -2")
                                .withEngine(engine)
                                .withContext(sqlExecutionContext)
                                .noLeakCheck()
                                .expectSize()
                                .returns("""
                                        phase\tstatus\tis_row_group_1
                                        stream_sending_data\tstarted\tfalse
                                        stream_sending_data\tfailed\ttrue
                                        """);
                    } finally {
                        nf.stopTracking(engine);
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
                    assertExportMode(engine, sqlExecutionContext, query, ParquetExportMode.DIRECT_PAGE_FRAME, ParquetExportMode.BATCH_COLUMNS);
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
                    String expectedError = "{\"query\":\"SELECT * FROM codec_invalid_test\",\"error\":\"invalid compression codec[invalid_codec], expected one of: uncompressed, snappy, gzip, brotli, zstd, lz4_raw, auto\",\"position\":0}";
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
                    final String query = "SELECT * FROM large_export_test";
                    try (TestHttpClient client = new TestHttpClient(); DirectUtf8Sink data = new DirectUtf8Sink(1 << 20)) {
                        exportParquet(client, data, query);
                        assertParquetMatchesQuery(engine, sqlExecutionContext, data, query, "large_export_test.parquet", null);
                    }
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
                                        client.assertGetParquet("/exp", 1346, params, null);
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
        Overrides.assumeLegacyEngine("tests legacy CoveringIndexRecordCursorFactory multi-key page-frame export without temp table");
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
                                        .withBatchPlanContaining("Index Scan", "covering index: sym")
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
                                        .withBatchPlanContaining("Index Scan", "covering index: sym")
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
                    assertExportMode(engine, sqlExecutionContext, "SELECT * FROM big", ParquetExportMode.CURSOR_BASED, ParquetExportMode.BATCH_COLUMNS);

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
                            final boolean isBatch = sqlExecutionContext.getQueryEngine() == QueryEngine.BATCH;
                            Assert.assertEquals(
                                    isBatch ? ParquetExportMode.BATCH_COLUMNS : ParquetExportMode.PAGE_FRAME_BACKED,
                                    ParquetExportMode.determineExportMode(factory, false, sqlExecutionContext)
                            );
                            Assert.assertEquals(
                                    isBatch ? ParquetExportMode.BATCH_COLUMNS : ParquetExportMode.CURSOR_BASED,
                                    ParquetExportMode.determineRecompiledExportMode(factory, sqlExecutionContext)
                            );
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
                            assertExportMode(engine, sqlExecutionContext, query, ParquetExportMode.CURSOR_BASED, ParquetExportMode.BATCH_COLUMNS);
                            exportParquet(httpClient, sink, query);
                            assertParquetMatchesQuery(engine, sqlExecutionContext, sink, definitions[i][0], "temp_table_before_" + i + ".parquet", "ts");

                            engine.execute("CREATE OR REPLACE VIEW " + viewName + " AS (" + definitions[i][1] + ")", sqlExecutionContext);
                            // the mode /exp gives the plan it compiles again
                            try (RecordCursorFactory factory = engine.select(query, sqlExecutionContext)) {
                                final ParquetExportMode expectedRecompiled = sqlExecutionContext.getQueryEngine() == QueryEngine.BATCH && i == 0
                                        ? ParquetExportMode.BATCH_COLUMNS
                                        : ParquetExportMode.TEMP_TABLE;
                                Assert.assertEquals(
                                        expectedRecompiled,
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
    public void testParquetExportOfRetypedColumnAfterParquetPartitionConvertedBack() throws Exception {
        // ALTER COLUMN TYPE turns v into a LONG, then day 1 turns into a Parquet partition and back to native, and day
        // 2 into a Parquet partition, whose file holds v as a LONG under v's original writer index. CONVERT TO NATIVE
        // of a table's only Parquet partition, then CONVERT TO PARQUET of another, can leave the metadata cache
        // reporting the table without Parquet partitions, so /exp may export it in a zero-copy mode that reads that
        // file, rather than through the cursor. The test pins no mode: in any of them, the file holds the rows of the
        // query.
        getExportTester()
                .run((engine, sqlExecutionContext) -> {
                    engine.execute("CREATE TABLE t (ts TIMESTAMP, a INT, v INT) TIMESTAMP(ts) PARTITION BY DAY", sqlExecutionContext);
                    engine.execute("""
                            INSERT INTO t VALUES
                                ('2024-01-01T00:00:00.000000Z', 1, 10),
                                ('2024-01-01T08:00:00.000000Z', 2, NULL),
                                ('2024-01-02T00:00:00.000000Z', 3, 30),
                                ('2024-01-03T00:00:00.000000Z', 4, 40)
                            """, sqlExecutionContext);
                    engine.execute("ALTER TABLE t ALTER COLUMN v TYPE LONG", sqlExecutionContext);
                    engine.execute("""
                            INSERT INTO t VALUES
                                ('2024-01-01T12:00:00.000000Z', 5, 5_000_000_000),
                                ('2024-01-02T12:00:00.000000Z', 6, 9_223_372_036_854_775_807)
                            """, sqlExecutionContext);
                    engine.execute("ALTER TABLE t CONVERT PARTITION TO PARQUET LIST '2024-01-01'", sqlExecutionContext);
                    engine.execute("ALTER TABLE t CONVERT PARTITION TO NATIVE LIST '2024-01-01'", sqlExecutionContext);
                    engine.execute("ALTER TABLE t CONVERT PARTITION TO PARQUET LIST '2024-01-02'", sqlExecutionContext);
                    assertQuery("SELECT name FROM table_partitions('t') WHERE isParquet")
                            .withEngine(engine)
                            .withContext(sqlExecutionContext)
                            .noLeakCheck()
                            .noRandomAccess()
                            .returns("name\n2024-01-02\n");

                    final String query = "SELECT * FROM t";
                    try (TestHttpClient httpClient = new TestHttpClient(); DirectUtf8Sink sink = new DirectUtf8Sink(16_384)) {
                        Assert.assertEquals(query, "200", requestParquetExport(httpClient, sink, query, 1000));
                        // The queries that check the export run once the server has ended it and freed what it held.
                        awaitEndedRequests(httpClient);
                        assertParquetMatchesQuery(engine, sqlExecutionContext, sink, query, "retyped_converted_back.parquet", "ts");
                    }
                    assertExportLog(engine, sqlExecutionContext, """
                            phase\tstatus\tmessage
                            stream_sending_data\tstarted\t
                            stream_sending_data\tfinished\t
                            success\tfinished\t
                            """);
                    assertQuery("SELECT * FROM read_parquet('retyped_converted_back.parquet')")
                            .withEngine(engine)
                            .withContext(sqlExecutionContext)
                            .noLeakCheck()
                            .expectSize()
                            .timestamp("ts")
                            .returns("""
                                    ts\ta\tv
                                    2024-01-01T00:00:00.000000Z\t1\t10
                                    2024-01-01T08:00:00.000000Z\t2\tnull
                                    2024-01-01T12:00:00.000000Z\t5\t5000000000
                                    2024-01-02T00:00:00.000000Z\t3\t30
                                    2024-01-02T12:00:00.000000Z\t6\t9223372036854775807
                                    2024-01-03T00:00:00.000000Z\t4\t40
                                    """);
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
                                assertExportMode(engine, sqlExecutionContext, shapes[i][0], ParquetExportMode.TEMP_TABLE, ParquetExportMode.BATCH_COLUMNS);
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
                                assertExportMode(engine, sqlExecutionContext, shapes[i][0], ParquetExportMode.CURSOR_BASED, ParquetExportMode.BATCH_COLUMNS);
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
                        final ParquetExportMode mode = sqlExecutionContext.getQueryEngine() == QueryEngine.BATCH
                                ? ParquetExportMode.BATCH_COLUMNS : ParquetExportMode.PAGE_FRAME_BACKED;
                        assertExportMode(compiler, sqlExecutionContext, tableQuery, mode);
                        exportParquet(testHttpClient, sink, tableQuery);
                        assertParquetMatchesQuery(engine, sqlExecutionContext, sink, tableQuery, "pq_hybrid.parquet", "ts");

                        assertExportMode(compiler, sqlExecutionContext, fileQuery, mode);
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
                                .withBatchPlanContaining("Index Scan", "covering index: symbol")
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
                                    .withBatchPlanContaining("Index Scan", "covering index: symbol")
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
    public void testParquetExportPageFrameBackedComputedViewRecreatedAfterCache() throws Exception {
        // ParquetExportMode.unwrapFactory unwraps StaleViewCheckFactory so a computed view uses
        // PAGE_FRAME_BACKED (LEGACY) or BATCH_COLUMNS (BATCH). ExportQueryProcessor must still
        // verify views before opening the unwrapped base factory so a redefined view is not
        // served stale from SelectCache.
        getExportTester()
                .run((engine, sqlExecutionContext) -> {
                    engine.execute(
                            "CREATE TABLE comp_view_t (ts TIMESTAMP, symbol SYMBOL, x INT) TIMESTAMP(ts) PARTITION BY DAY",
                            sqlExecutionContext
                    );
                    engine.execute("""
                            INSERT INTO comp_view_t VALUES
                                ('2024-01-01T00:00:00.000000Z', 'AAPL', 1),
                                ('2024-01-01T00:00:01.000000Z', 'MSFT', 2)""", sqlExecutionContext);
                    engine.execute(
                            "CREATE VIEW comp_view_v AS (SELECT ts, symbol, x * 10 AS x10 FROM comp_view_t)",
                            sqlExecutionContext
                    );

                    final String query = "SELECT * FROM comp_view_v";
                    try (RecordCursorFactory factory = engine.select(query, sqlExecutionContext)) {
                        final ParquetExportMode expectedMode = sqlExecutionContext.getQueryEngine() == QueryEngine.BATCH
                                ? ParquetExportMode.BATCH_COLUMNS
                                : ParquetExportMode.PAGE_FRAME_BACKED;
                        Assert.assertEquals(expectedMode, ParquetExportMode.determineExportMode(factory, false, sqlExecutionContext));
                    }

                    try (
                            TestHttpClient httpClient = new TestHttpClient();
                            var sink = new DirectUtf8Sink(16_384)
                    ) {
                        httpClient.setKeepConnection(true);
                        // Second request hits SelectCache on the same keep-alive connection.
                        for (int i = 0; i < 2; i++) {
                            exportParquet(httpClient, sink, query);
                            assertParquetMatchesQuery(engine, sqlExecutionContext, sink, query, "comp_view_before_" + i + ".parquet", "ts");
                        }

                        engine.execute(
                                "ALTER VIEW comp_view_v AS (SELECT ts, symbol, x * 100 AS x10 FROM comp_view_t WHERE symbol = 'AAPL')",
                                sqlExecutionContext
                        );

                        exportParquet(httpClient, sink, query);
                        assertParquetMatchesQuery(engine, sqlExecutionContext, sink, query, "comp_view_after.parquet", "ts");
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
                    httpClient.assertGetParquet(serverMain.getHttpServerPort(), "/exp", "200", 1346, "basic_parquet_test");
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
                    testHttpClient.assertGet("/exp", "PAR1\u0015\u0000\u0015j\u0015:,\u0015", params, null, null);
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
                    testHttpClient.assertGetParquet("/exp", 1_451, params, "SELECT * FROM row_group_valid_test");

                    params.put("row_group_size", "5000");
                    testHttpClient.assertGetParquet("/exp", 400, params, "SELECT * FROM row_group_valid_test");

                    params.put("row_group_size", "5010");
                    testHttpClient.assertGetParquet("/exp", 400, params, "SELECT * FROM row_group_valid_test");

                    params.put("row_group_size", "1500");
                    testHttpClient.assertGetParquet("/exp", 1_190, params, "SELECT * FROM row_group_valid_test");

                    params.put("row_group_size", "1510");
                    testHttpClient.assertGetParquet("/exp", 1_190, params, "SELECT * FROM row_group_valid_test");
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
                    assertExportMode(engine, sqlExecutionContext, query, ParquetExportMode.TEMP_TABLE, ParquetExportMode.TEMP_TABLE);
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
    public void testParquetExportBatchColumns() throws Exception {
        getExportTester().withQueryEngine(QueryEngine.BATCH).withForceSendFragmentationChunkSize(509).run((engine, ctx) -> {
            engine.execute("create table b as (select x, (x % 13)::symbol s, ('str' || x)::varchar v, rnd_double_array(1,3) a, "
                    + "timestamp_sequence(0,1) ts from long_sequence(7001)) timestamp(ts) partition by day", ctx);
            try (SqlCompiler compiler = engine.getSqlCompiler();
                 TestHttpClient client = new TestHttpClient();
                 DirectUtf8Sink bytes = new DirectUtf8Sink(16384)) {
                final String[] queries = {
                        "select * from b",
                        "select x, x * 2 z, s, v, ts from b",
                        "select x * 2 z, s, v, a, ts from b where x % 3 = 1 order by ts desc",
                        "select x::decimal(25,0) d, ('non-inline payload ' || x)::string txt, array[x::double, 2d] a from b"
                };
                final String[] timestamps = {"ts", "ts", null, null};
                for (int i = 0; i < queries.length; i++) {
                    final String query = queries[i];
                    ctx.setQueryEngine(QueryEngine.BATCH);
                    try (RecordCursorFactory factory = compiler.compile(query, ctx).getRecordCursorFactory()) {
                        Assert.assertEquals("BATCH_COLUMNS", ParquetExportMode.determineExportMode(factory, false, ctx).name());
                    }
                    exportParquet(client, bytes, query);
                    assertParquetMatchesQuery(engine, ctx, bytes, query, "batch-columns.parquet", timestamps[i]);
                    bytes.clear();
                }
                engine.execute("alter table b add column late int", ctx);
                engine.execute("insert into b (x, s, ts, late) values (7002, 'end', '1970-01-02', 5)", ctx);
                engine.execute("alter table b convert partition to parquet list '1970-01-01'", ctx);
                engine.execute("alter table b alter column x type varchar", ctx);
                final String query = "select x, late, a, s, v, ts from b order by ts desc";
                exportParquet(client, bytes, query);
                assertParquetMatchesQuery(engine, ctx, bytes, query, "batch-converted.parquet", null);
            }
        });
    }

    @Test
    public void testParquetExportTempTableOnBatchEngine() throws Exception {
        assertBatchExportModes(getExportTester().withQueryEngine(QueryEngine.BATCH), "stored_bin");
    }

    @Test
    public void testParquetExportTempTableOnBatchEngineWithExplicitReads() throws Exception {
        // the export asks the plan for the page frames of its scan, which then maps the column files rather than read
        // them explicitly: a stored BINARY column passes on from the frames as it does where every scan maps them
        assertBatchExportModes(getExportTester().withQueryEngine(QueryEngine.BATCH).withBatchReadMode(ScanReadMode.IO), "stored_bin_io");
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
                        assertExportMode(engine, sqlExecutionContext, query, ParquetExportMode.CURSOR_BASED, ParquetExportMode.BATCH_COLUMNS);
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


                    testHttpClient.assertGetParquet("/exp", 2196, tableName);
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

    /**
     * Asserts the mode the Parquet export chooses for {@code query}, which it compiles as the export does, asking for
     * the page frames of the plan's scan.
     */
    private static void assertExportMode(
            SqlCompiler compiler,
            SqlExecutionContext sqlExecutionContext,
            String query,
            ParquetExportMode expectedExportMode
    ) throws Exception {
        sqlExecutionContext.setPageFrameRead(true);
        try (RecordCursorFactory factory = compiler.compile(query, sqlExecutionContext).getRecordCursorFactory()) {
            Assert.assertEquals(query, expectedExportMode, ParquetExportMode.determineExportMode(factory, false, sqlExecutionContext));
        } finally {
            sqlExecutionContext.setPageFrameRead(false);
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
            if (sqlExecutionContext.getQueryEngine() == QueryEngine.BATCH) {
                final String csv = httpClient.getSink().toString();
                Assert.assertTrue(csv.startsWith("\"QUERY PLAN\"\r\n"));
                TestUtils.assertContains(csv, "Group By");
                TestUtils.assertContains(csv, "keys: [symbol]");
                TestUtils.assertContains(csv, "values: [sum(price) AS total]");
            } else {
                TestUtils.assertEquals(expectedCsv, httpClient.getSink());
            }
            // one compile ahead of the DDL and one recompile after it
            Assert.assertEquals(2, requestCompileCount.get());
        } finally {
            engine.getSqlCompilerPool().setPoolListener(null);
        }
    }

    /**
     * Asserts that the server's copy export log counts {@code expected} rows of exports that populate a temp table,
     * two of each such export: it starts and finishes populating it.
     */
    private static void assertTempTablesPopulated(CairoEngine engine, SqlExecutionContext sqlExecutionContext, int expected) throws Exception {
        final StringSink log = new StringSink();
        printSqlToString(engine, sqlExecutionContext, "SELECT count() FROM sys.copy_export_log WHERE phase = 'populating_data_to_temp_table'", log);
        TestUtils.assertEquals("count\n" + expected + "\n", log);
    }

    // Exports the query through a connection that the network facade parks and then drops, and
    // checks what the export leaves behind.
    private static void assertExportCutOff(
            CairoEngine engine,
            SqlExecutionContext sqlExecutionContext,
            AtomicInteger sendCount,
            String query,
            ParquetExportMode expectedLegacyMode,
            ParquetExportMode expectedBatchMode,
            String expectedLog
    ) throws Exception {
        assertExportMode(engine, sqlExecutionContext, query, expectedLegacyMode, expectedBatchMode);
        sendCount.set(0);
        try (TestHttpClient httpClient = new TestHttpClient()) {
            HttpClient.Request req = httpClient.getHttpClient().newRequest("localhost", 9001);
            req.GET().url("/exp").query("query", query).query("fmt", "parquet");
            try {
                req.send().await();
                Assert.fail("the server must drop the connection");
            } catch (HttpClientException e) {
                TestUtils.assertContains(e.getMessage(), "peer disconnect");
            }
        }
        Assert.assertEquals(2, sendCount.get());
        // The server releases the export when it drops the connection.
        assertEventually(() -> Assert.assertEquals(-1, engine.getCopyExportContext().getActiveExportId()));
        assertExportLog(engine, sqlExecutionContext, expectedLog);
        new QueryAssertion(engine, sqlExecutionContext, () -> {
        }, "SELECT count() FROM tables() WHERE table_name LIKE 'zzz.copy.%'")
                .noLeakCheck()
                .noRandomAccess()
                .expectSize()
                .returns("count\n0\n");
    }

    // Asserts the log rows of the latest export.
    private static String lastExportLogId(CairoEngine engine, SqlExecutionContext sqlExecutionContext) throws SqlException {
        final StringSink sink = new StringSink();
        printSqlToString(engine, sqlExecutionContext, "SELECT id FROM sys.copy_export_log LIMIT -1", sink);
        return sink.subSequence(sink.indexOf("\n") + 1, sink.length() - 1).toString();
    }

    private static void assertExportLog(CairoEngine engine, SqlExecutionContext sqlExecutionContext, String expected) throws Exception {
        final String id = lastExportLogId(engine, sqlExecutionContext);
        new QueryAssertion(engine, sqlExecutionContext, () -> {
        }, "SELECT phase, status, message FROM sys.copy_export_log WHERE id = '" + id + "'")
                .noLeakCheck()
                .returns(expected);
    }

    private static void assertExportMode(
            CairoEngine engine,
            SqlExecutionContext sqlExecutionContext,
            String query,
            ParquetExportMode expectedLegacyMode,
            ParquetExportMode expectedBatchMode
    ) throws SqlException {
        try (RecordCursorFactory factory = engine.select(query, sqlExecutionContext)) {
            final boolean isDescending = factory.getScanDirection() == RecordCursorFactory.SCAN_DIRECTION_BACKWARD;
            final ParquetExportMode expected = sqlExecutionContext.getQueryEngine() == QueryEngine.BATCH
                    ? expectedBatchMode
                    : expectedLegacyMode;
            Assert.assertEquals(query, expected, ParquetExportMode.determineExportMode(factory, isDescending, sqlExecutionContext));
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

    // Returns once the server has ended the requests it received before this query: its single worker
    // serves the query only after it has ended those requests and freed what they held.
    private static void awaitEndedRequests(TestHttpClient httpClient) {
        httpClient.assertGet(
                "/exec",
                "{\"query\":\"SELECT 1\",\"columns\":[{\"name\":\"1\",\"type\":\"INT\"}],\"timestamp\":-1,\"dataset\":[[1]],\"count\":1}",
                "SELECT 1"
        );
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

    // Creates table tp (a INT, ts TIMESTAMP): a day partition converted to 4 Parquet row groups of 1000 rows, then
    // a native partition of 1 row.
    private static void createTableWithParquetPartition(CairoEngine engine, SqlExecutionContext sqlExecutionContext) throws SqlException {
        engine.execute("CREATE TABLE tp (a INT, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY", sqlExecutionContext);
        engine.execute("INSERT INTO tp SELECT x::INT, timestamp_sequence('2024-01-01', 20_000_000) FROM long_sequence(4_000)", sqlExecutionContext);
        engine.execute("INSERT INTO tp VALUES (0, '2024-01-02T00:00:00.000000Z')", sqlExecutionContext);
        engine.execute("ALTER TABLE tp CONVERT PARTITION TO PARQUET LIST '2024-01-01'", sqlExecutionContext);
    }

    // The configuration of an export server whose page frames hold at most pageFrameMaxRows rows, whose
    // Parquet partitions have row groups of 1000 rows, and whose query memory limit queryMemoryLimit gives.
    private static DefaultTestCairoConfiguration newExportConfiguration(int pageFrameMaxRows, LongSupplier queryMemoryLimit) {
        final String copyRoot = root + "/export";
        return new DefaultTestCairoConfiguration(root) {
            private final AtomicLong copyIdGenerator = new AtomicLong();

            @Override
            public @NotNull LongSupplier getCopyIDSupplier() {
                return copyIdGenerator::getAndIncrement;
            }

            @Override
            public int getPartitionEncoderParquetRowGroupSize() {
                return 1000;
            }

            @Override
            public long getQueryMemoryLimitBytes() {
                return queryMemoryLimit.getAsLong();
            }

            @Override
            public CharSequence getSqlCopyExportRoot() {
                return copyRoot;
            }

            @Override
            public CharSequence getSqlCopyInputRoot() {
                return copyRoot;
            }

            @Override
            public int getSqlPageFrameMaxRows() {
                return pageFrameMaxRows;
            }

            @Override
            public boolean mangleTableDirNames() {
                return false;
            }
        };
    }

    // Requests the query as a Parquet file of rowGroupSize-row row groups and returns the status code.
    private static String requestParquetExport(TestHttpClient httpClient, DirectUtf8Sink sink, String query, int rowGroupSize) {
        HttpClient.Request req = httpClient.getHttpClient().newRequest("localhost", 9001);
        req.GET().url("/exp");
        req.query("query", query);
        req.query("fmt", "parquet");
        req.query("row_group_size", Integer.toString(rowGroupSize));
        return httpClient.reqToSink(req, sink, null, null, null, null);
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

    /**
     * Asserts that the Parquet export of the batch engine, which {@code tester} runs, materializes a temp table for a
     * computed BINARY column and for rows in descending order alone, which the server's copy export log shows, and
     * streams a stored BINARY column from the frames of the plan's scan; and that each export holds the rows the query
     * returns, which the files named after {@code filePrefix} keep.
     */
    private void assertBatchExportModes(HttpQueryTestBuilder tester, String filePrefix) throws Exception {
        tester.run((engine, sqlExecutionContext) -> {
            engine.execute(
                    "CREATE TABLE stored_bin AS (SELECT x, rnd_bin(1, 8, 2) sb, timestamp_sequence(0, 1_000_000L) ts FROM long_sequence(5)) TIMESTAMP(ts) PARTITION BY DAY",
                    sqlExecutionContext
            );
            final String[] queries = {
                    "SELECT x, from_base64('QUJD') b, ts FROM stored_bin",
                    "SELECT x, sb FROM stored_bin",
                    "SELECT x, sb, ts FROM stored_bin ORDER BY ts DESC"
            };
            final String[] timestamps = {"ts", null, null};
            final ParquetExportMode[] modes = {ParquetExportMode.TEMP_TABLE, ParquetExportMode.BATCH_COLUMNS, ParquetExportMode.TEMP_TABLE};
            try (
                    SqlCompiler compiler = engine.getSqlCompiler();
                    TestHttpClient httpClient = new TestHttpClient();
                    var sink = new DirectUtf8Sink(16_384)
            ) {
                int tempTables = 0;
                for (int i = 0; i < queries.length; i++) {
                    sqlExecutionContext.setQueryEngine(QueryEngine.BATCH);
                    assertExportMode(compiler, sqlExecutionContext, queries[i], modes[i]);
                    exportParquet(httpClient, sink, queries[i]);
                    // the oracle runs on legacy
                    sqlExecutionContext.setQueryEngine(QueryEngine.LEGACY);
                    assertParquetMatchesQuery(engine, sqlExecutionContext, sink, queries[i], filePrefix + i + ".parquet", timestamps[i]);
                    // the export of a temp table logs that it starts and finishes populating it
                    tempTables += modes[i] == ParquetExportMode.TEMP_TABLE ? 2 : 0;
                    final StringSink log = new StringSink();
                    printSqlToString(engine, sqlExecutionContext, "SELECT count() FROM sys.copy_export_log WHERE phase = 'populating_data_to_temp_table'", log);
                    TestUtils.assertEquals(queries[i], "count\n" + tempTables + "\n", log);
                }
            }
        });
    }

    // Writes the received Parquet file to the export root.
    private static void writeExportFile(CairoEngine engine, DirectUtf8Sink parquetData, String fileName) {
        final int size = parquetData.size();
        final Path path = Path.getThreadLocal(root);
        path.concat("export").concat(fileName).$();
        Files.mkdirs(path, engine.getConfiguration().getMkDirMode());
        final long fd = Files.openRW(path.$(), CairoConfiguration.O_NONE);
        try {
            Files.truncate(fd, size);
            Assert.assertEquals(size, Files.write(fd, parquetData.ptr(), size, 0));
        } finally {
            Files.close(fd);
        }
    }

    // Exports the query through /exp in row groups of rowGroupSize rows, and asserts that the export finished and
    // that the file, fileName.parquet in the export root, holds the rows of the query. The query selects the
    // designated timestamp ts in ascending order, which the file keeps.
    private void assertExportMatchesQuery(
            CairoEngine engine,
            SqlExecutionContext sqlExecutionContext,
            String query,
            ParquetExportMode expectedLegacyMode,
            ParquetExportMode expectedBatchMode,
            int rowGroupSize,
            String fileName
    ) throws Exception {
        assertExportMode(engine, sqlExecutionContext, query, expectedLegacyMode, expectedBatchMode);
        try (TestHttpClient httpClient = new TestHttpClient(); DirectUtf8Sink sink = new DirectUtf8Sink(16_384)) {
            Assert.assertEquals(query, "200", requestParquetExport(httpClient, sink, query, rowGroupSize));
            // The queries that check the export run once the server has ended it and freed what it held.
            awaitEndedRequests(httpClient);
            assertParquetMatchesQuery(engine, sqlExecutionContext, sink, query, fileName + ".parquet", "ts");
        }
        assertExportLog(engine, sqlExecutionContext, """
                phase\tstatus\tmessage
                stream_sending_data\tstarted\t
                stream_sending_data\tfinished\t
                success\tfinished\t
                """);
    }

    // Exports a query with a NULL column n of five rows, a bare NULL or a CASE whose branches are all
    // NULL, through /exp, and compares the file with the query that casts the NULL to STRING. timestamp
    // names the designated timestamp read_parquet() reports for the file, or is null when it reports none.
    private void assertNullColumnExport(
            CairoEngine engine,
            SqlExecutionContext sqlExecutionContext,
            String query,
            ParquetExportMode expectedLegacyMode,
            ParquetExportMode expectedBatchMode,
            String fileName,
            @Nullable String timestamp
    ) throws Exception {
        assertExportMode(engine, sqlExecutionContext, query, expectedLegacyMode, expectedBatchMode);
        try (TestHttpClient httpClient = new TestHttpClient(); DirectUtf8Sink sink = new DirectUtf8Sink(16_384)) {
            exportParquet(httpClient, sink, query);
            final String stringQuery = query.replace("NULL n", "NULL::STRING n").replace("THEN NULL END", "THEN NULL::STRING END");
            assertParquetMatchesQuery(engine, sqlExecutionContext, sink, stringQuery, fileName + ".parquet", timestamp);
        }
        new QueryAssertion(engine, sqlExecutionContext, () -> {
        }, "SELECT typeOf(n) type, count() FROM read_parquet('" + fileName + ".parquet') WHERE n IS NULL")
                .noLeakCheck()
                .expectSize()
                .returns("type\tcount\nSTRING\t5\n");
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
        final var assertion = assertQuery("read_parquet('" + filename + "')")
                .withEngine(engine)
                .withContext(sqlExecutionContext)
                .noLeakCheck()
                .expectSize()
                .timestamp(timestamp);
        if (sqlExecutionContext.getQueryEngine() == QueryEngine.BATCH) {
            assertion.noRandomAccess();
        }
        assertion.returns(expected);
    }

    // Exports the query through /exp, under the query memory limit exportMemoryLimit, to the client that nf
    // makes the server wait for. Asserts that the export finished and that the file, fileName.parquet in
    // the export root, holds the rows of the query, and returns the number of decode buffers the export
    // allocated. nf keeps the peaks of the export. queryMemoryLimit holds the limit the server applies. The
    // query selects the designated timestamp ts in ascending order, which the file keeps.
    private long assertSlowClientExport(
            CairoEngine engine,
            SqlExecutionContext sqlExecutionContext,
            SlowClientNetworkFacade nf,
            AtomicLong queryMemoryLimit,
            long exportMemoryLimit,
            String query,
            ParquetExportMode expectedMode,
            int rowGroupSize,
            String fileName
    ) throws Exception {
        assertExportMode(engine, sqlExecutionContext, query, expectedMode, ParquetExportMode.BATCH_COLUMNS);
        try (TestHttpClient httpClient = new TestHttpClient(); DirectUtf8Sink sink = new DirectUtf8Sink(16_384)) {
            final long allocations;
            queryMemoryLimit.set(exportMemoryLimit);
            try {
                nf.startRecording(0);
                final long allocationCount = HybridColumnMaterializer.getDecodeBufferAllocationCountForTesting();
                Assert.assertEquals(query, "200", requestParquetExport(httpClient, sink, query, rowGroupSize));
                // The server releases the export entry under the lock that getActiveExportId() takes, after
                // the export, which orders the read of the allocation count after the export.
                assertEventually(() -> Assert.assertEquals(-1, engine.getCopyExportContext().getActiveExportId()));
                allocations = HybridColumnMaterializer.getDecodeBufferAllocationCountForTesting() - allocationCount;
                awaitEndedRequests(httpClient);
            } finally {
                // The queries that check the export run without its limit.
                queryMemoryLimit.set(0);
            }
            assertParquetMatchesQuery(engine, sqlExecutionContext, sink, query, fileName + ".parquet", "ts");
            assertExportLog(engine, sqlExecutionContext, """
                    phase\tstatus\tmessage
                    stream_sending_data\tstarted\t
                    stream_sending_data\tfinished\t
                    success\tfinished\t
                    """);
            return allocations;
        }
    }

    // Exports the query through /exp to fileName.parquet in the export root, asserts that the file holds the
    // rows of the query, and asserts that the decoded frames charged the query's memory tracker while the
    // export ran and that the tracker held no memory when it went back to its pool. The query selects the
    // designated timestamp ts in ascending order, which the file keeps.
    private void assertExportReleasesCleanTracker(
            CairoEngine engine,
            SqlExecutionContext sqlExecutionContext,
            TrackerReleaseNetworkFacade nf,
            String query,
            String fileName
    ) throws Exception {
        assertExportMode(engine, sqlExecutionContext, query, ParquetExportMode.PAGE_FRAME_BACKED, ParquetExportMode.BATCH_COLUMNS);
        nf.track(engine, query, false);
        try (TestHttpClient httpClient = new TestHttpClient(); DirectUtf8Sink sink = new DirectUtf8Sink(16_384)) {
            Assert.assertEquals(query, "200", requestParquetExport(httpClient, sink, query, 1000));
            assertEventually(() -> Assert.assertEquals(-1, engine.getCopyExportContext().getActiveExportId()));
            awaitEndedRequests(httpClient);
            nf.assertReleasedClean();
            assertParquetMatchesQuery(engine, sqlExecutionContext, sink, query, fileName + ".parquet", "ts");
        }
        assertExportLog(engine, sqlExecutionContext, """
                phase\tstatus\tmessage
                stream_sending_data\tstarted\t
                stream_sending_data\tfinished\t
                success\tfinished\t
                """);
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

    // The network of a server whose client reads slowly. At every send, it records the peaks of the memory
    // the Parquet exporters hold and of the memory the table readers map, and it fails the chosen send as
    // a client that went away does.
    private static class SlowClientNetworkFacade extends NetworkFacadeImpl {
        private final AtomicLong exporterMemoryBefore = new AtomicLong();
        private final AtomicLong exporterMemoryPeak = new AtomicLong();
        private final AtomicInteger failedSend = new AtomicInteger();
        private final AtomicLong readerMemoryBefore = new AtomicLong();
        private final AtomicLong readerMemoryPeak = new AtomicLong();
        private final AtomicInteger sendCount = new AtomicInteger();

        @Override
        public int sendRaw(long fd, long buffer, int bufferLen) {
            exporterMemoryPeak.accumulateAndGet(Unsafe.getMemUsedByTag(MemoryTag.NATIVE_PARQUET_EXPORTER), Math::max);
            readerMemoryPeak.accumulateAndGet(Unsafe.getMemUsedByTag(MemoryTag.MMAP_TABLE_READER), Math::max);
            if (sendCount.incrementAndGet() == failedSend.get()) {
                return -1;
            }
            return super.sendRaw(fd, buffer, bufferLen);
        }

        // The peak of the exporters' memory at the sends since startRecording(), over their memory then.
        long getExporterMemoryGrowth() {
            return exporterMemoryPeak.get() - exporterMemoryBefore.get();
        }

        // The peak of the memory the table readers map at the sends since startRecording(), over that
        // memory then.
        long getReaderMemoryGrowth() {
            return readerMemoryPeak.get() - readerMemoryBefore.get();
        }

        int getSendCount() {
            return sendCount.get();
        }

        // Starts recording the sends from now on, and fails the failedSend-th of them, or none when 0.
        void startRecording(int failedSend) {
            final long exporterMemory = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_PARQUET_EXPORTER);
            exporterMemoryBefore.set(exporterMemory);
            exporterMemoryPeak.set(exporterMemory);
            final long readerMemory = Unsafe.getMemUsedByTag(MemoryTag.MMAP_TABLE_READER);
            readerMemoryBefore.set(readerMemory);
            readerMemoryPeak.set(readerMemory);
            sendCount.set(0);
            this.failedSend.set(failedSend);
        }
    }

    // The network of a server that watches the memory tracker of one query: at every send while the query
    // runs, it records the peak of the tracker's usage, and the provider's release listener records the usage
    // the tracker holds when it goes back to its pool. In cut-off mode, it also parks the query's export and
    // then drops its connection.
    private static class TrackerReleaseNetworkFacade extends NetworkFacadeImpl {
        private final AtomicBoolean isCutOff = new AtomicBoolean();
        private final AtomicBoolean isParked = new AtomicBoolean();
        private final AtomicLong peakUsed = new AtomicLong();
        private final AtomicLong queryId = new AtomicLong(-1);
        private final AtomicReference<MemoryTracker> tracker = new AtomicReference<>();
        private final AtomicLong usedAtRelease = new AtomicLong(-1);
        private volatile CairoEngine engine;

        @Override
        public int sendRaw(long fd, long buffer, int bufferLen) {
            final MemoryTracker tracker = this.tracker.get();
            if (tracker != null && usedAtRelease.get() == -1 && engine.getQueryRegistry().getEntry(queryId.get()) != null) {
                final long used = tracker.getUsed();
                peakUsed.accumulateAndGet(used, Math::max);
                if (isCutOff.get()) {
                    if (isParked.get()) {
                        // The send that resumes the parked export finds the peer gone.
                        isCutOff.set(false);
                        return -1;
                    }
                    if (used > 0) {
                        // The socket is full: the export parks while it holds decoded frames.
                        isParked.set(true);
                        return 0;
                    }
                }
            }
            return super.sendRaw(fd, buffer, bufferLen);
        }

        // Asserts that the query charged its tracker while it ran and that the tracker went back to its pool
        // holding no memory, then stops watching.
        void assertReleasedClean() {
            stopTracking(engine);
            Assert.assertNotNull("the query must register", tracker.get());
            Assert.assertTrue("the decoded frames must charge the tracker", peakUsed.get() > 0);
            Assert.assertNotEquals("the tracker must go back to its pool", -1, usedAtRelease.get());
            Assert.assertEquals("memory the tracker held when it went back to its pool", 0, usedAtRelease.get());
            tracker.set(null);
        }

        // Waits until the tracker of the watched query goes back to its pool.
        void awaitRelease() throws Exception {
            assertEventually(() -> Assert.assertNotEquals("the tracker must go back to its pool", -1, usedAtRelease.get()));
        }

        // Removes the listeners that track() sets on the engine.
        void stopTracking(CairoEngine engine) {
            engine.getQueryRegistry().setListener(null);
            ((PerQueryMemoryTrackerProvider) engine.getMemoryTrackerProvider()).setReleaseListener(null);
        }

        // Watches the tracker of the next query of the given text that the engine registers. With isCutOff, the
        // first send of the query at which the tracker holds memory finds the socket full, which parks the export
        // while it holds decoded frames, and the next send finds the peer gone, which makes the server drop the
        // connection and free the parked export.
        void track(CairoEngine engine, String query, boolean isCutOff) {
            this.engine = engine;
            peakUsed.set(0);
            usedAtRelease.set(-1);
            tracker.set(null);
            isParked.set(false);
            this.isCutOff.set(isCutOff);
            engine.getQueryRegistry().setListener((registeredQuery, registeredQueryId, executionContext) -> {
                if (Chars.equals(registeredQuery, query) && tracker.get() == null) {
                    queryId.set(registeredQueryId);
                    tracker.set(executionContext.getMemoryTracker());
                }
            });
            // Until it goes back to its pool, the tracker belongs to the query, so the first release of the
            // tracker after the query has registered is the query's.
            ((PerQueryMemoryTrackerProvider) engine.getMemoryTrackerProvider()).setReleaseListener(released -> {
                if (released == tracker.get()) {
                    usedAtRelease.compareAndSet(-1, released.getUsed());
                }
            });
        }
    }
}
