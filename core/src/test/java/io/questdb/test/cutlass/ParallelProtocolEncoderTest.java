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

package io.questdb.test.cutlass;

import io.questdb.ServerMain;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.security.AllowAllSecurityContext;
import io.questdb.cairo.sql.AtomicBooleanCircuitBreaker;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.CompiledQuery;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.batch.ResultBatch;
import io.questdb.mp.continuation.TaskWait;
import io.questdb.std.BitSet;
import io.questdb.std.IntList;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.MemoryTrackerWorkload;
import io.questdb.std.ObjList;
import io.questdb.std.Unsafe;
import io.questdb.test.AbstractBootstrapTest;
import io.questdb.test.TestServerMain;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.HttpURLConnection;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.net.URI;
import java.net.URLEncoder;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.concurrent.atomic.AtomicReference;
import java.util.zip.GZIPInputStream;

/**
 * End-to-end deterministic tests for parallel driver-side batch protocol encoding (M3-Part2)
 * across HTTP CSV (/exp), HTTP JSON (/exec), and PGWire (text, binary, mixed) running on a real
 * multi-worker {@link ServerMain}.
 */
public class ParallelProtocolEncoderTest extends AbstractBootstrapTest {
    private static final short FORMAT_BINARY = 1;
    private static final short FORMAT_TEXT = 0;
    private static final int PROTOCOL_VERSION_3_0 = 196_608;
    private static final int SOCKET_TIMEOUT_MS = 30_000;

    @Test
    public void testEarlyDisconnectToTopCancellationAndMemoryLimitFallback() throws Exception {
        assertMemoryLeak(() -> {
            createDummyConfiguration(
                    "shared.worker.count=4",
                    "cairo.sql.query.engine=batch",
                    "http.send.buffer.size=4096",
                    "pg.send.buffer.size=4096"
            );
            try (ServerMain server = TestServerMain.createWithManualWalRun(getServerMainArgs())) {
                server.start();
                final CairoEngine engine = server.getEngine();
                final int httpPort = server.getHttpServerPort();
                final int pgPort = server.getPgWireServerPort();

                executeDdl(engine, """
                        CREATE TABLE big_life AS (
                            SELECT
                                x AS id,
                                (x % 1000)::INT AS k,
                                x * 7 AS v,
                                (x * 0.125)::DOUBLE AS d,
                                'sym_' || (x % 16) AS s,
                                'payload_' || x AS c,
                                timestamp_sequence('2024-01-01T00:00:00.000000Z', 1_000_000L) AS ts
                            FROM long_sequence(120_000)
                        ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""");

                // 1. Early client disconnect mid-stream on HTTP CSV, HTTP JSON, and PGWire.
                abruptDisconnectHttp(httpPort, "/exp?fmt=csv&query_engine=batch&query="
                        + encodeUrl("SELECT ts, k, v, d, s, c FROM big_life"));
                abruptDisconnectHttp(httpPort, "/exec?query_engine=batch&query="
                        + encodeUrl("SELECT ts, k, v, d, s, c FROM big_life"));
                abruptDisconnectPg(pgPort, "SELECT ts, k, v, d, s, c FROM big_life");

                // Server must stay healthy and return exact results after disconnects.
                final String healthCsvBatch = fetchHttp(httpPort, "/exp?fmt=csv&query_engine=batch&query="
                        + encodeUrl("SELECT count() FROM big_life"), false);
                final String healthCsvLegacy = fetchHttp(httpPort, "/exp?fmt=csv&query_engine=legacy&query="
                        + encodeUrl("SELECT count() FROM big_life"), false);
                TestUtils.assertEquals(healthCsvLegacy, healthCsvBatch);

                // 2. Direct ResultBatch checks: parallel activation, small-query skip, toTop() re-execution,
                // and mid-stream cancellation with zero native memory leaks.
                verifyDirectResultBatchLifecycle(engine);
            }

            // 3. Tight query memory limit (512 KiB) forces clean OOM fallback without failing queries.
            createDummyConfiguration(
                    "shared.worker.count=4",
                    "cairo.sql.query.engine=batch",
                    "cairo.query.memory.limit.bytes=524288",
                    "http.send.buffer.size=4096",
                    "pg.send.buffer.size=4096"
            );
            try (ServerMain server = TestServerMain.createWithManualWalRun(getServerMainArgs())) {
                server.start();
                final CairoEngine engine = server.getEngine();
                final int httpPort = server.getHttpServerPort();
                final int pgPort = server.getPgWireServerPort();

                executeDdl(engine, """
                        CREATE TABLE tight_mem AS (
                            SELECT
                                x AS id,
                                (x % 100)::INT AS k,
                                'sym_' || (x % 8) AS s,
                                lpad('x', 80, 'a') || x AS c,
                                timestamp_sequence('2024-01-01T00:00:00.000000Z', 1_000_000L) AS ts
                            FROM long_sequence(30_000)
                        ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""");

                final String sql = "SELECT ts, id, k, s, c FROM tight_mem";
                assertHttpEqual(httpPort, "/exp?fmt=csv&query=" + encodeUrl(sql), false);
                assertHttpEqual(httpPort, "/exec?query=" + encodeUrl(sql), false);
                try (WireClient legacy = new WireClient(pgPort, "legacy");
                     WireClient batch = new WireClient(pgPort, "batch")) {
                    assertWireEqual("tight_mem pg text",
                            legacy.extendedQuery(sql, new short[]{FORMAT_TEXT}, 0),
                            batch.extendedQuery(sql, new short[]{FORMAT_TEXT}, 0));
                    assertWireEqual("tight_mem pg binary",
                            legacy.extendedQuery(sql, new short[]{FORMAT_BINARY}, 0),
                            batch.extendedQuery(sql, new short[]{FORMAT_BINARY}, 0));
                }
            }
        });
    }

    @Test
    public void testMidStreamRowErrorAcrossParallelMorsels() throws Exception {
        assertMemoryLeak(() -> {
            createDummyConfiguration(
                    "shared.worker.count=4",
                    "cairo.sql.query.engine=batch",
                    "http.send.buffer.size=4096",
                    "pg.send.buffer.size=4096"
            );
            try (ServerMain server = TestServerMain.createWithManualWalRun(getServerMainArgs())) {
                server.start();
                final CairoEngine engine = server.getEngine();
                final int httpPort = server.getHttpServerPort();
                final int pgPort = server.getPgWireServerPort();

                executeDdl(engine, """
                        CREATE TABLE big_err AS (
                            SELECT
                                x AS id,
                                'row_' || x AS txt,
                                timestamp_sequence('2024-01-01T00:00:00.000000Z', 1_000_000L) AS ts
                            FROM long_sequence(80_000)
                        ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""");

                final String errSql = "SELECT id, txt, (10::DECIMAL(10, 0) / (id - 50_000)::DECIMAL(10, 0)) AS q FROM big_err";

                // 1. HTTP JSON mid-stream error: exact preceding rows, error text, and errorPos.
                assertHttpEqual(httpPort, "/exec?query=" + encodeUrl(errSql), false);

                // 2. PGWire text and binary mid-stream error + post-error connection health.
                try (WireClient legacy = new WireClient(pgPort, "legacy");
                     WireClient batch = new WireClient(pgPort, "batch")) {
                    final WireResult lText = legacy.extendedQuery(errSql, new short[]{FORMAT_TEXT}, 0);
                    final WireResult bText = batch.extendedQuery(errSql, new short[]{FORMAT_TEXT}, 0);
                    Assert.assertNotNull("expected LEGACY text error", lText.error);
                    Assert.assertEquals(lText.error, bText.error);
                    Assert.assertEquals(49_999, bText.rows.size());
                    assertWireEqual("mid-stream err text", lText, bText);

                    final WireResult lBin = legacy.extendedQuery(errSql, new short[]{FORMAT_BINARY}, 0);
                    final WireResult bBin = batch.extendedQuery(errSql, new short[]{FORMAT_BINARY}, 0);
                    Assert.assertNotNull("expected LEGACY binary error", lBin.error);
                    Assert.assertEquals(lBin.error, bBin.error);
                    Assert.assertEquals(49_999, bBin.rows.size());
                    assertWireEqual("mid-stream err binary", lBin, bBin);

                    assertWireEqual("post-error health",
                            legacy.simpleQuery("SELECT count() FROM big_err"),
                            batch.simpleQuery("SELECT count() FROM big_err"));
                }
            }
        });
    }

    @Test
    public void testMixedFallbackAndEncodedBatchesWithLimitAndSkip() throws Exception {
        assertMemoryLeak(() -> {
            // 2 MiB query memory limit with 4 workers sets ParallelEncodeContext maxBlockBytes to
            // 64 KiB, so a single 70 KiB VARCHAR forces deterministic fallback for its batch while
            // neighboring normal batches encode in parallel into pooled EncodedBlocks.
            createDummyConfiguration(
                    "shared.worker.count=4",
                    "cairo.sql.query.engine=batch",
                    "cairo.query.memory.limit.bytes=2097152",
                    "http.send.buffer.size=131072",
                    "pg.send.buffer.size=131072"
            );
            try (ServerMain server = TestServerMain.createWithManualWalRun(getServerMainArgs())) {
                server.start();
                final CairoEngine engine = server.getEngine();
                final int httpPort = server.getHttpServerPort();
                final int pgPort = server.getPgWireServerPort();

                // Batch 0 falls back (row 1 has 70 KiB string); Batches 1..5 encode; later batch
                // around row 12_000 falls back; trailing batches encode again.
                executeDdl(engine, """
                        CREATE TABLE mixed_fb AS (
                            SELECT
                                x AS id,
                                (x % 97)::INT AS k,
                                'sym_' || (x % 16) AS s,
                                CASE
                                    WHEN x = 1 OR x = 12_000 THEN lpad('BIG_' || x || '_', 70_000, 'X')
                                    ELSE 'ok_' || x
                                END::VARCHAR AS c,
                                timestamp_sequence('2024-01-01T00:00:00.000000Z', 1_000_000L) AS ts
                            FROM long_sequence(30_000)
                        ) TIMESTAMP(ts) PARTITION BY HOUR BYPASS WAL""");

                // Batch 0 encodes; Batch 1 (row 3_000) falls back; Batch 2+ encode again.
                executeDdl(engine, """
                        CREATE TABLE mixed_fb_b1 AS (
                            SELECT
                                x AS id,
                                (x % 97)::INT AS k,
                                'sym_' || (x % 16) AS s,
                                CASE
                                    WHEN x = 3_000 THEN lpad('MID_', 70_000, 'Y')
                                    ELSE 'ok_' || x
                                END::VARCHAR AS c,
                                timestamp_sequence('2024-01-01T00:00:00.000000Z', 1_000_000L) AS ts
                            FROM long_sequence(30_000)
                        ) TIMESTAMP(ts) PARTITION BY HOUR BYPASS WAL""");

                // Directly confirm both fallback and encoded batches occur and column accessors
                // return 0/null on encoded batches.
                try (SqlExecutionContextImpl ctx = new SqlExecutionContextImpl(engine, 4);
                     SqlCompiler compiler = engine.getSqlCompiler();
                     MemoryTracker tracker = engine.getMemoryTrackerProvider().acquire(AllowAllSecurityContext.INSTANCE, 1, MemoryTrackerWorkload.QUERY)) {
                    ctx.with(AllowAllSecurityContext.INSTANCE, null, null);
                    ctx.setQueryEngine(QueryEngine.BATCH);
                    ctx.setMemoryTracker(tracker);
                    final CompiledQuery cc = compiler.compile("SELECT ts, id, k, s, c FROM mixed_fb", ctx);
                    try (RecordCursorFactory factory = cc.getRecordCursorFactory();
                         RecordCursor cursor = factory.getCursor(ctx)) {
                        final ResultBatch rb = ResultBatch.of(cursor);
                        Assert.assertNotNull(rb);
                        rb.enableParallelCsv(factory.getMetadata(), ',', 0, Long.MAX_VALUE);
                        Assert.assertTrue(rb.isParallelEncodeEnabled());
                        int fallbackBatches = 0;
                        int encodedBatches = 0;
                        long totalRows = 0;
                        while (rb.ensureRows()) {
                            if (rb.hasEncodedBlock()) {
                                encodedBatches++;
                                Assert.assertFalse(rb.canReadByColumn());
                                Assert.assertEquals(0L, rb.contiguousAddress(0, 3));
                                Assert.assertNull(rb.denseColumn(0));
                                Assert.assertNull(rb.mappedColumn(0));
                                Assert.assertNull(rb.getSymbolTable(3));
                            } else {
                                fallbackBatches++;
                            }
                            final int rem = rb.remaining();
                            rb.skip(rem);
                            totalRows += rem;
                        }
                        Assert.assertEquals(30_000L, totalRows);
                        Assert.assertTrue("expected fallback batches", fallbackBatches > 0);
                        Assert.assertTrue("expected encoded batches", encodedBatches > 0);
                    } finally {
                        ctx.setMemoryTracker(null);
                    }
                }

                final String fbSql = "SELECT ts, id, k, s, c FROM mixed_fb";
                final String fbB1Sql = "SELECT ts, id, k, s, c FROM mixed_fb_b1";
                final String fbLimSql = "SELECT ts, id, k, s, c FROM mixed_fb WHERE id % 2 = 0 LIMIT 100, 15_000";
                final String fbLimTopSql = "SELECT ts, id, k, s, c FROM mixed_fb LIMIT 25_000";

                // HTTP JSON: leading comma parity across fallback -> encoded and encoded -> fallback -> encoded.
                assertHttpEqual(httpPort, "/exec?query=" + encodeUrl(fbSql), false);
                assertHttpEqual(httpPort, "/exec?query=" + encodeUrl(fbB1Sql), false);
                assertHttpEqual(httpPort, "/exec?count=true&query=" + encodeUrl(fbLimSql), false);

                // HTTP CSV: limit=lo,hi across fallback Batch 0 -> encoded Batch 1, with and without count=true,
                // plus SQL LIMIT exercising BatchLimit slicing from raw Batch 0 to encoded Batch 1.
                assertHttpEqual(httpPort, "/exp?fmt=csv&limit=2000,25000&query=" + encodeUrl(fbSql), false);
                assertHttpEqual(httpPort, "/exp?fmt=csv&limit=2000,25000&count=true&query=" + encodeUrl(fbSql), false);
                assertHttpEqual(httpPort, "/exp?fmt=csv&query=" + encodeUrl(fbLimSql), false);
                assertHttpEqual(httpPort, "/exp?fmt=csv&query=" + encodeUrl(fbLimTopSql), false);
                assertHttpEqual(httpPort, "/exp?fmt=csv&query=" + encodeUrl(fbB1Sql), false);

                // PGWire text & binary across mixed fallback + encoded batches and BatchLimit.
                try (WireClient legacy = new WireClient(pgPort, "legacy");
                     WireClient batch = new WireClient(pgPort, "batch")) {
                    for (String q : new String[]{fbSql, fbB1Sql, fbLimSql, fbLimTopSql}) {
                        assertWireEqual("mixed pg text: " + q,
                                legacy.extendedQuery(q, new short[]{FORMAT_TEXT}, 0),
                                batch.extendedQuery(q, new short[]{FORMAT_TEXT}, 0));
                        assertWireEqual("mixed pg binary: " + q,
                                legacy.extendedQuery(q, new short[]{FORMAT_BINARY}, 0),
                                batch.extendedQuery(q, new short[]{FORMAT_BINARY}, 0));
                    }
                }
            }
        });
    }

    @Test
    public void testMultiMorselHttpCsvAndJsonParity() throws Exception {
        assertMemoryLeak(() -> {
            createDummyConfiguration(
                    "shared.worker.count=4",
                    "cairo.sql.query.engine=batch",
                    "http.send.buffer.size=8192"
            );
            try (ServerMain server = TestServerMain.createWithManualWalRun(getServerMainArgs())) {
                server.start();
                final CairoEngine engine = server.getEngine();
                final int httpPort = server.getHttpServerPort();

                createMultiMorselTable(engine, "http_big", 100_000);
                // Convert early hourly partitions to Parquet to verify mixed native + Parquet partitions.
                executeDdl(engine, "ALTER TABLE http_big CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-01T10:00:00.000000Z'");

                final String fullSql = "SELECT ts, id, b, k, v, d, s, c, u FROM http_big";
                // Full multi-morsel scan (CSV & JSON) vs LEGACY.
                assertHttpEqual(httpPort, "/exp?fmt=csv&query=" + encodeUrl(fullSql), false);
                assertHttpEqual(httpPort, "/exp?fmt=csv&delimiter=;&nm=true&query=" + encodeUrl(fullSql), false);
                assertHttpEqual(httpPort, "/exec?query=" + encodeUrl(fullSql), false);
                assertHttpEqual(httpPort, "/exec?nm=true&count=true&quoteLargeNum=true&query=" + encodeUrl(fullSql), false);

                // Parallel vs single-driver M3-Part1 hint parity (CSV & JSON).
                final String parallelCsv = fetchHttp(httpPort, "/exp?fmt=csv&query_engine=batch&query=" + encodeUrl(fullSql), false);
                final String singleCsv = fetchHttp(httpPort, "/exp?fmt=csv&query_engine=batch&query="
                        + encodeUrl("SELECT /*+ parallel(1) */ ts, id, b, k, v, d, s, c, u FROM http_big"), false);
                TestUtils.assertEquals("parallel vs parallel(1) CSV", singleCsv, parallelCsv);
                final String parallelJson = fetchHttp(httpPort, "/exec?nm=true&query_engine=batch&query=" + encodeUrl(fullSql), false);
                final String singleJson = fetchHttp(httpPort, "/exec?nm=true&query_engine=batch&query="
                        + encodeUrl("SELECT /*+ parallel(1) */ ts, id, b, k, v, d, s, c, u FROM http_big"), false);
                TestUtils.assertEquals("parallel vs parallel(1) JSON", singleJson, parallelJson);

                // Skewed / reordered / duplicated cols= on JSON.
                assertHttpEqual(httpPort, "/exec?cols=c,ts,id,id,s&query=" + encodeUrl(fullSql), false);

                // Interleaved empty morsels (leading empty, middle empty, 1-row morsels, trailing empty).
                final String[] filterQueries = {
                        "SELECT ts, id, k, v, d, s, c FROM http_big WHERE id > 25_000 AND id <= 45_000",
                        "SELECT ts, id, k, v, d, s, c FROM http_big WHERE (id / 12_000) % 2 = 1",
                        "SELECT ts, id, k, v, d, s, c FROM http_big WHERE id % 15_000 = 1",
                        "SELECT ts, id, k, v, d, s, c FROM http_big WHERE id < 0"
                };
                for (String q : filterQueries) {
                    assertHttpEqual(httpPort, "/exp?fmt=csv&query=" + encodeUrl(q), false);
                    assertHttpEqual(httpPort, "/exec?count=true&query=" + encodeUrl(q), false);
                }

                // SQL LIMIT boundaries: exact batch boundary, mid-batch, offset, 0, 1, negative, large negative, lagging, filtered.
                final String[] limitQueries = {
                        "SELECT ts, id, k, v, d, s, c FROM http_big LIMIT 16_384",
                        "SELECT ts, id, k, v, d, s, c FROM http_big LIMIT 15_000",
                        "SELECT ts, id, k, v, d, s, c FROM http_big LIMIT 1000, 25_000",
                        "SELECT ts, id, k, v, d, s, c FROM http_big LIMIT 0",
                        "SELECT ts, id, k, v, d, s, c FROM http_big LIMIT 1",
                        "SELECT ts, id, k, v, d, s, c FROM http_big LIMIT -500",
                        "SELECT ts, id, k, v, d, s, c FROM http_big LIMIT -20_000",
                        "SELECT ts, id, k, v, d, s, c FROM http_big WHERE id % 2 = 0 LIMIT -20_000",
                        "SELECT ts, id, k, v, d, s, c FROM http_big WHERE id % 2 = 0 LIMIT 0, -20_000",
                        "SELECT ts, id, k, v, d, s, c FROM http_big WHERE id % 3 = 0 LIMIT 12_345"
                };
                for (String q : limitQueries) {
                    assertHttpEqual(httpPort, "/exp?fmt=csv&query=" + encodeUrl(q), false);
                    assertHttpEqual(httpPort, "/exec?count=true&query=" + encodeUrl(q), false);
                }

                // HTTP limit=lo,hi parameter (skip + stop + count=true on both CSV and JSON).
                assertHttpEqual(httpPort, "/exp?fmt=csv&limit=100,25000&query=" + encodeUrl(fullSql), false);
                assertHttpEqual(httpPort, "/exp?fmt=csv&limit=100,25000&count=true&query=" + encodeUrl(fullSql), false);
                assertHttpEqual(httpPort, "/exp?fmt=csv&limit=0,0&query=" + encodeUrl(fullSql), false);
                assertHttpEqual(httpPort, "/exp?fmt=csv&limit=0,0&count=true&query=" + encodeUrl(fullSql), false);
                assertHttpEqual(httpPort, "/exec?limit=100,25000&count=true&query=" + encodeUrl(fullSql), false);
                assertHttpEqual(httpPort, "/exec?limit=5000,30000&count=true&query=" + encodeUrl(fullSql), false);
                assertHttpEqual(httpPort, "/exec?limit=1,1&count=true&query=" + encodeUrl(fullSql), false);
            }
        });
    }

    @Test
    public void testMultiMorselPGWireParityAndPortalSuspension() throws Exception {
        assertMemoryLeak(() -> {
            createDummyConfiguration(
                    "shared.worker.count=4",
                    "cairo.sql.query.engine=batch",
                    "pg.send.buffer.size=8192"
            );
            try (ServerMain server = TestServerMain.createWithManualWalRun(getServerMainArgs())) {
                server.start();
                final CairoEngine engine = server.getEngine();
                final int pgPort = server.getPgWireServerPort();

                createMultiMorselTable(engine, "pg_big", 100_000);
                executeDdl(engine, "ALTER TABLE pg_big CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-01T10:00:00.000000Z'");

                final String allCols = "SELECT ts, id, b, k, v, d, s, c, u FROM pg_big";
                final String allColsSingle = "SELECT /*+ parallel(1) */ ts, id, b, k, v, d, s, c, u FROM pg_big";
                final String fixedOnly = "SELECT ts, id, b, k, v, d FROM pg_big";
                final short[] mixed = {
                        FORMAT_BINARY, FORMAT_TEXT, FORMAT_BINARY, FORMAT_TEXT,
                        FORMAT_BINARY, FORMAT_TEXT, FORMAT_BINARY, FORMAT_TEXT, FORMAT_BINARY
                };

                try (WireClient legacy = new WireClient(pgPort, "legacy");
                     WireClient batch = new WireClient(pgPort, "batch")) {
                    // Simple text, extended text, extended binary (Stage 2A + Stage 2B), mixed.
                    assertWireEqual("pg simple all", legacy.simpleQuery(allCols), batch.simpleQuery(allCols));
                    final WireResult batchTextAll = batch.extendedQuery(allCols, new short[]{FORMAT_TEXT}, 0);
                    assertWireEqual("pg ext text all",
                            legacy.extendedQuery(allCols, new short[]{FORMAT_TEXT}, 0),
                            batchTextAll);
                    assertWireEqual("pg ext text vs parallel(1)",
                            batch.extendedQuery(allColsSingle, new short[]{FORMAT_TEXT}, 0),
                            batchTextAll);
                    final WireResult batchBinAll = batch.extendedQuery(allCols, new short[]{FORMAT_BINARY}, 0);
                    assertWireEqual("pg ext binary all",
                            legacy.extendedQuery(allCols, new short[]{FORMAT_BINARY}, 0),
                            batchBinAll);
                    assertWireEqual("pg ext binary vs parallel(1)",
                            batch.extendedQuery(allColsSingle, new short[]{FORMAT_BINARY}, 0),
                            batchBinAll);
                    assertWireEqual("pg ext mixed all",
                            legacy.extendedQuery(allCols, mixed, 0),
                            batch.extendedQuery(allCols, mixed, 0));
                    assertWireEqual("pg ext binary fixed",
                            legacy.extendedQuery(fixedOnly, new short[]{FORMAT_BINARY}, 0),
                            batch.extendedQuery(fixedOnly, new short[]{FORMAT_BINARY}, 0));

                    // Empty morsels interleaved with non-empty morsels.
                    final String sparse = "SELECT ts, id, k, v, d, s, c FROM pg_big WHERE (id / 10_000) % 2 = 1";
                    assertWireEqual("pg sparse binary",
                            legacy.extendedQuery(sparse, new short[]{FORMAT_BINARY}, 0),
                            batch.extendedQuery(sparse, new short[]{FORMAT_BINARY}, 0));
                    assertWireEqual("pg sparse text",
                            legacy.extendedQuery(sparse, new short[]{FORMAT_TEXT}, 0),
                            batch.extendedQuery(sparse, new short[]{FORMAT_TEXT}, 0));

                    // SQL LIMIT boundaries including 0, positive, offset, large negative, and lagging negative.
                    final String limFiltered = "SELECT ts, id, k, v, d, s, c FROM pg_big WHERE id % 2 = 0 LIMIT 12_345";
                    assertWireEqual("pg limit filtered binary",
                            legacy.extendedQuery(limFiltered, new short[]{FORMAT_BINARY}, 0),
                            batch.extendedQuery(limFiltered, new short[]{FORMAT_BINARY}, 0));
                    final String limOffset = "SELECT ts, id, k, v, d, s, c FROM pg_big LIMIT 500, 18_000";
                    assertWireEqual("pg limit offset text",
                            legacy.extendedQuery(limOffset, new short[]{FORMAT_TEXT}, 0),
                            batch.extendedQuery(limOffset, new short[]{FORMAT_TEXT}, 0));
                    final String[] pgExtraLimits = {
                            "SELECT ts, id, k, v, d, s, c FROM pg_big LIMIT 0",
                            "SELECT ts, id, k, v, d, s, c FROM pg_big LIMIT -20_000",
                            "SELECT ts, id, k, v, d, s, c FROM pg_big WHERE id % 2 = 0 LIMIT -20_000",
                            "SELECT ts, id, k, v, d, s, c FROM pg_big WHERE id % 2 = 0 LIMIT 0, -20_000"
                    };
                    for (String q : pgExtraLimits) {
                        assertWireEqual("pg limit text: " + q,
                                legacy.extendedQuery(q, new short[]{FORMAT_TEXT}, 0),
                                batch.extendedQuery(q, new short[]{FORMAT_TEXT}, 0));
                        assertWireEqual("pg limit binary: " + q,
                                legacy.extendedQuery(q, new short[]{FORMAT_BINARY}, 0),
                                batch.extendedQuery(q, new short[]{FORMAT_BINARY}, 0));
                    }

                    // Portal suspension + resume with fixed and varying maxRows across batch boundaries.
                    final String portalSql = "SELECT ts, id, k, v, d, s, c FROM pg_big LIMIT 25_000";
                    assertWireEqual("pg portal maxRows=1000 binary",
                            legacy.extendedQuery(portalSql, new short[]{FORMAT_BINARY}, 1000),
                            batch.extendedQuery(portalSql, new short[]{FORMAT_BINARY}, 1000));
                    assertWireEqual("pg portal maxRows=2048 text",
                            legacy.extendedQuery(portalSql, new short[]{FORMAT_TEXT}, 2048),
                            batch.extendedQuery(portalSql, new short[]{FORMAT_TEXT}, 2048));
                    assertWireEqual("pg portal varying maxRows binary",
                            legacy.extendedQueryVaryingMaxRows(portalSql, new short[]{FORMAT_BINARY}, new int[]{13, 2048, 500, 777, 0}),
                            batch.extendedQueryVaryingMaxRows(portalSql, new short[]{FORMAT_BINARY}, new int[]{13, 2048, 500, 777, 0}));
                    assertWireEqual("pg portal varying maxRows text",
                            legacy.extendedQueryVaryingMaxRows(portalSql, new short[]{FORMAT_TEXT}, new int[]{7, 1024, 3333, 0}),
                            batch.extendedQueryVaryingMaxRows(portalSql, new short[]{FORMAT_TEXT}, new int[]{7, 1024, 3333, 0}));
                }
            }
        });
    }

    @Test
    public void testReadyGatherDeferredOpenAndMidStreamToTop() throws Exception {
        assertMemoryLeak(() -> {
            createDummyConfiguration(
                    "shared.worker.count=4",
                    "cairo.sql.query.engine=batch",
                    "http.send.buffer.size=8192",
                    "pg.send.buffer.size=8192"
            );
            try (ServerMain server = TestServerMain.createWithManualWalRun(getServerMainArgs())) {
                server.start();
                final CairoEngine engine = server.getEngine();
                final int httpPort = server.getHttpServerPort();
                final int pgPort = server.getPgWireServerPort();

                // 1. Multi-driver ReadyGather on a non-designated-timestamp table.
                executeDdl(engine, """
                        CREATE TABLE unordered_big AS (
                            SELECT
                                x AS id,
                                (x % 97)::INT AS k,
                                'sym_' || (x % 16) AS s,
                                'txt_' || x AS c
                            FROM long_sequence(40_000)
                        )""");

                final String unordSql = "SELECT id, k, s, c FROM unordered_big";
                try (SqlExecutionContextImpl ctx = new SqlExecutionContextImpl(engine, 4);
                     SqlCompiler compiler = engine.getSqlCompiler()) {
                    ctx.with(AllowAllSecurityContext.INSTANCE, null, null);
                    ctx.setQueryEngine(QueryEngine.BATCH);
                    final CompiledQuery cc = compiler.compile(unordSql, ctx);
                    try (RecordCursorFactory factory = cc.getRecordCursorFactory();
                         RecordCursor cursor = factory.getCursor(ctx)) {
                        final ResultBatch rb = ResultBatch.of(cursor);
                        Assert.assertNotNull(rb);
                        rb.enableParallelCsv(factory.getMetadata(), ',', 0, Long.MAX_VALUE);
                        Assert.assertTrue("ReadyGather must enable parallel encoding", rb.isParallelEncodeEnabled());
                        int encoded = 0;
                        long rows = 0;
                        while (rb.ensureRows()) {
                            if (rb.hasEncodedBlock()) {
                                encoded++;
                            }
                            final int rem = rb.remaining();
                            rb.skip(rem);
                            rows += rem;
                        }
                        Assert.assertEquals(40_000L, rows);
                        Assert.assertTrue("ReadyGather must emit driver-encoded blocks", encoded > 0);
                    }
                }

                // Exact sorted-row multiset parity across HTTP CSV, HTTP JSON, PG text, and PG binary.
                final String legacyCsv = fetchHttp(httpPort, "/exp?fmt=csv&query_engine=legacy&query=" + encodeUrl(unordSql), false);
                final String batchCsv = fetchHttp(httpPort, "/exp?fmt=csv&query_engine=batch&query=" + encodeUrl(unordSql), false);
                assertSortedLinesEqual("ready gather csv", legacyCsv, batchCsv);

                final String legacyJson = fetchHttp(httpPort, "/exec?nm=true&query_engine=legacy&query=" + encodeUrl(unordSql), false);
                final String batchJson = fetchHttp(httpPort, "/exec?nm=true&query_engine=batch&query=" + encodeUrl(unordSql), false);
                assertSortedJsonDatasetEqual("ready gather json", legacyJson, batchJson);

                try (WireClient legacy = new WireClient(pgPort, "legacy");
                     WireClient batch = new WireClient(pgPort, "batch")) {
                    assertWireMultisetEqual("ready gather pg text",
                            legacy.extendedQuery(unordSql, new short[]{FORMAT_TEXT}, 0),
                            batch.extendedQuery(unordSql, new short[]{FORMAT_TEXT}, 0));
                    assertWireMultisetEqual("ready gather pg binary",
                            legacy.extendedQuery(unordSql, new short[]{FORMAT_BINARY}, 0),
                            batch.extendedQuery(unordSql, new short[]{FORMAT_BINARY}, 0));
                }

                // 2. Deferred BatchOpen (isOpenPending() == true) exercising ResultBatch.onOpenSettled()
                // across CSV, JSON (with cols= skew), PG (with binary formatCodes), and disable-while-pending.
                executeDdl(engine, """
                        CREATE TABLE open_big AS (
                            SELECT
                                x AS id,
                                (x % 97)::INT AS k,
                                'sym_' || (x % 16) AS s,
                                'val_' || x AS c,
                                timestamp_sequence('2024-01-01T00:00:00.000000Z', 1_000_000L) AS ts
                            FROM long_sequence(40_000)
                        ) TIMESTAMP(ts) PARTITION BY HOUR BYPASS WAL""");
                executeDdl(engine, "CREATE TABLE wal_gate (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");

                final String deferredSql = "SELECT ts, id, k, s, c FROM open_big WHERE ts >= (SELECT CASE WHEN wait_wal_table('wal_gate') THEN '2024-01-01T00:00:00.000000Z'::TIMESTAMP ELSE '2024-01-01T00:00:00.000000Z'::TIMESTAMP END)";
                final long scratchSize = 256 * 1024;
                final long scratch = Unsafe.malloc(scratchSize, MemoryTag.NATIVE_DEFAULT);
                try (SqlExecutionContextImpl ctx = new SqlExecutionContextImpl(engine, 4);
                     SqlCompiler compiler = engine.getSqlCompiler()) {
                    ctx.with(AllowAllSecurityContext.INSTANCE, null, null);
                    ctx.setQueryEngine(QueryEngine.BATCH);

                    // 2a. CSV deferred open.
                    verifyDeferredOpenProtocol(engine, compiler, ctx, deferredSql, 0, scratch, scratchSize);
                    // 2b. JSON deferred open with skewed cols.
                    verifyDeferredOpenProtocol(engine, compiler, ctx, deferredSql, 1, scratch, scratchSize);
                    // 2c. PG deferred open with mixed binary/text formatCodes.
                    verifyDeferredOpenProtocol(engine, compiler, ctx, deferredSql, 2, scratch, scratchSize);
                    // 2d. Disable while open is pending prevents attach on settle.
                    verifyDeferredOpenProtocol(engine, compiler, ctx, deferredSql, 3, scratch, scratchSize);

                    // 3. Mid-stream toTop() while encoded blocks are in flight, re-enabling parallel
                    // encoding on Pass 2 with identical byte output and zero native memory leaks.
                    final CompiledQuery cc = compiler.compile("SELECT ts, id, k, s, c FROM open_big", ctx);
                    try (RecordCursorFactory factory = cc.getRecordCursorFactory();
                         RecordCursor cursor = factory.getCursor(ctx)) {
                        final RecordMetadata meta = factory.getMetadata();
                        final ResultBatch rb1 = ResultBatch.of(cursor);
                        Assert.assertNotNull(rb1);
                        rb1.enableParallelCsv(meta, ',', 0, Long.MAX_VALUE);
                        Assert.assertTrue(rb1.isParallelEncodeEnabled());
                        // Consume only 2 batches while parallel drivers have encoded blocks queued.
                        for (int b = 0; b < 2; b++) {
                            Assert.assertTrue(rb1.ensureRows());
                            rb1.skip(rb1.remaining());
                        }
                        cursor.toTop();
                        final ResultBatch rb2 = ResultBatch.of(cursor);
                        Assert.assertNotNull(rb2);
                        rb2.enableParallelCsv(meta, ',', 0, Long.MAX_VALUE);
                        Assert.assertTrue("Pass 2 after mid-stream toTop() must re-enable parallel encoding", rb2.isParallelEncodeEnabled());
                        long pass2Rows = 0;
                        long pass2Bytes = 0;
                        int pass2Encoded = 0;
                        while (rb2.ensureRows()) {
                            if (rb2.hasEncodedBlock()) {
                                pass2Encoded++;
                                final int rem = rb2.remaining();
                                while (true) {
                                    pass2Bytes += rb2.copyEncodedBytes(rem, false, scratch, scratchSize);
                                    if (rb2.isEncodedSliceComplete()) {
                                        pass2Rows += rb2.consumeCompletedEncodedRows();
                                        break;
                                    }
                                }
                            } else {
                                final int rem = rb2.remaining();
                                rb2.skip(rem);
                                pass2Rows += rem;
                            }
                        }
                        Assert.assertEquals(40_000L, pass2Rows);
                        Assert.assertTrue("Pass 2 must emit driver-encoded blocks", pass2Encoded > 0);
                        Assert.assertTrue("Pass 2 must produce encoded CSV bytes", pass2Bytes > 0);

                        // Pass 3 verifies exact byte parity against Pass 2.
                        cursor.toTop();
                        final ResultBatch rb3 = ResultBatch.of(cursor);
                        Assert.assertNotNull(rb3);
                        rb3.enableParallelCsv(meta, ',', 0, Long.MAX_VALUE);
                        Assert.assertTrue(rb3.isParallelEncodeEnabled());
                        long pass3Rows = 0;
                        long pass3Bytes = 0;
                        while (rb3.ensureRows()) {
                            Assert.assertTrue(rb3.hasEncodedBlock());
                            final int rem = rb3.remaining();
                            while (true) {
                                pass3Bytes += rb3.copyEncodedBytes(rem, false, scratch, scratchSize);
                                if (rb3.isEncodedSliceComplete()) {
                                    pass3Rows += rb3.consumeCompletedEncodedRows();
                                    break;
                                }
                            }
                        }
                        Assert.assertEquals(pass2Rows, pass3Rows);
                        Assert.assertEquals(pass2Bytes, pass3Bytes);
                    }
                } finally {
                    Unsafe.free(scratch, scratchSize, MemoryTag.NATIVE_DEFAULT);
                }
            }
        });
    }

    @Test
    public void testTightBuffersOversizedRowsGzipAndFragmentation() throws Exception {
        assertMemoryLeak(() -> {
            createDummyConfiguration(
                    "shared.worker.count=4",
                    "cairo.sql.query.engine=batch",
                    "http.send.buffer.size=512",
                    "http.allow.deflate.before.send=true",
                    "pg.send.buffer.size=512"
            );
            try (ServerMain server = TestServerMain.createWithManualWalRun(getServerMainArgs())) {
                server.start();
                final CairoEngine engine = server.getEngine();
                final int httpPort = server.getHttpServerPort();
                final int pgPort = server.getPgWireServerPort();

                // Each individual column fits inside the 512B HTTP send buffer while the combined
                // oversized row (~1,200B) spans multiple send-buffer flushes, plus a separate 2,500B
                // column for PGWire streaming parity.
                executeDdl(engine, """
                        CREATE TABLE tight_big AS (
                            SELECT
                                x AS id,
                                (x % 97)::INT AS k,
                                'sym_' || (x % 11) AS s,
                                CASE
                                    WHEN x % 4096 = 17 THEN lpad('BIG"quote,line', 350, 'A')
                                    WHEN x % 7 = 0 THEN NULL
                                    WHEN x % 7 = 1 THEN 'esc"comma,semi;slash\\\\nl\\n' || x
                                    ELSE 'val_' || x
                                END::VARCHAR AS c1,
                                CASE WHEN x % 4096 = 17 THEN lpad('MID"row', 350, 'B') ELSE 'm_' || x END::VARCHAR AS c2,
                                CASE WHEN x % 4096 = 17 THEN lpad('END"row', 350, 'C') ELSE 'e_' || x END::VARCHAR AS c3,
                                CASE WHEN x % 4096 = 17 THEN lpad('HUGE', 2_500, 'Z') ELSE 'h_' || x END::VARCHAR AS huge_pg,
                                timestamp_sequence('2024-01-01T00:00:00.000000Z', 1_000_000L) AS ts
                            FROM long_sequence(25_000)
                        ) TIMESTAMP(ts) PARTITION BY HOUR BYPASS WAL""");

                final String httpSql = "SELECT ts, id, k, s, c1, c2, c3 FROM tight_big";
                // Plain and gzip HTTP CSV & JSON under 512B send buffer with >1KB oversized rows.
                assertHttpEqual(httpPort, "/exp?fmt=csv&query=" + encodeUrl(httpSql), false);
                assertHttpEqual(httpPort, "/exp?fmt=csv&query=" + encodeUrl(httpSql), true);
                assertHttpEqual(httpPort, "/exec?query=" + encodeUrl(httpSql), false);
                assertHttpEqual(httpPort, "/exec?query=" + encodeUrl(httpSql), true);
                assertHttpEqual(httpPort, "/exec?cols=c1,id,c2,ts,c3&query=" + encodeUrl(httpSql), true);

                // PGWire text under 512B send buffer (rows up to ~430B fit LEGACY text while
                // triggering thousands of mid-block send-buffer flushes and resumes).
                final String pgTextSql = "SELECT ts, id, k, s, c1 FROM tight_big";
                // PGWire binary under 512B send buffer with 2.5KB single-column oversized rows.
                final String pgBinSql = "SELECT ts, id, k, s, c1, huge_pg FROM tight_big";
                try (WireClient legacy = new WireClient(pgPort, "legacy");
                     WireClient batch = new WireClient(pgPort, "batch")) {
                    assertWireEqual("tight pg text",
                            legacy.extendedQuery(pgTextSql, new short[]{FORMAT_TEXT}, 0),
                            batch.extendedQuery(pgTextSql, new short[]{FORMAT_TEXT}, 0));
                    assertWireEqual("tight pg binary oversized",
                            legacy.extendedQuery(pgBinSql, new short[]{FORMAT_BINARY}, 0),
                            batch.extendedQuery(pgBinSql, new short[]{FORMAT_BINARY}, 0));
                    // Parallel encoded blocks also stream >512B PG text DataRows cleanly without error.
                    final WireResult hugeTextBatch = batch.extendedQuery(pgBinSql, new short[]{FORMAT_TEXT}, 0);
                    Assert.assertNull("parallel pg text oversized should not error", hugeTextBatch.error);
                    Assert.assertEquals("parallel pg text oversized row count", 25_000, hugeTextBatch.rows.size());
                    Assert.assertTrue("oversized row 16 should contain 2500-byte payload",
                            hugeTextBatch.rows.getQuick(16).length > 2_500);
                }
            }
        });
    }

    private static void abruptDisconnectHttp(int port, String pathAndQuery) throws IOException {
        try (Socket socket = new Socket()) {
            socket.connect(new InetSocketAddress("127.0.0.1", port), SOCKET_TIMEOUT_MS);
            socket.setSoTimeout(SOCKET_TIMEOUT_MS);
            socket.setSoLinger(true, 0);
            final OutputStream out = socket.getOutputStream();
            final String req = "GET " + pathAndQuery + " HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n";
            out.write(req.getBytes(StandardCharsets.US_ASCII));
            out.flush();
            final InputStream in = socket.getInputStream();
            final byte[] buf = new byte[4096];
            int total = 0;
            while (total < 4096) {
                final int n = in.read(buf, total, buf.length - total);
                if (n <= 0) {
                    break;
                }
                total += n;
            }
            Assert.assertTrue("expected partial HTTP response before disconnect", total > 0);
        }
    }

    private static void abruptDisconnectPg(int port, String sql) throws IOException {
        try (WireClient client = new WireClient(port, "batch")) {
            client.socket.setSoLinger(true, 0);
            final byte[] sqlBytes = cString(sql);
            final ByteBuffer body = ByteBuffer.allocate(sqlBytes.length);
            body.put(sqlBytes);
            client.send('Q', body);
            // Read only the first 4 KB of wire bytes, then immediately close the socket.
            final byte[] buf = new byte[4096];
            int total = 0;
            while (total < 4096) {
                final int n = client.in.read(buf, total, buf.length - total);
                if (n <= 0) {
                    break;
                }
                total += n;
            }
            Assert.assertTrue("expected partial PGWire response before disconnect", total > 0);
        }
    }

    private static void assertHttpEqual(int port, String basePathAndQuery, boolean isGzip) throws IOException {
        final String legacy = fetchHttp(port, basePathAndQuery + "&query_engine=legacy", isGzip);
        final String batch = fetchHttp(port, basePathAndQuery + "&query_engine=batch", isGzip);
        TestUtils.assertEquals("HTTP parity mismatch for " + basePathAndQuery + " (gzip=" + isGzip + ")", legacy, batch);
    }

    private static void assertSortedJsonDatasetEqual(String label, String expectedJson, String actualJson) {
        final String prefix = "{\"dataset\":[";
        final String suffixMarker = "],\"count\":";
        Assert.assertTrue(label + " expected prefix", expectedJson.startsWith(prefix));
        Assert.assertTrue(label + " actual prefix", actualJson.startsWith(prefix));
        final int expEnd = expectedJson.lastIndexOf(suffixMarker);
        final int actEnd = actualJson.lastIndexOf(suffixMarker);
        Assert.assertTrue(label + " expected suffix", expEnd > prefix.length());
        Assert.assertTrue(label + " actual suffix", actEnd > prefix.length());
        Assert.assertEquals(label + " trailing metadata", expectedJson.substring(expEnd), actualJson.substring(actEnd));
        final String expBody = expectedJson.substring(prefix.length(), expEnd);
        final String actBody = actualJson.substring(prefix.length(), actEnd);
        final String[] expRows = expBody.split("\\],\\[");
        final String[] actRows = actBody.split("\\],\\[");
        Assert.assertEquals(label + " row count", expRows.length, actRows.length);
        for (int i = 0; i < expRows.length; i++) {
            expRows[i] = stripEdgeBrackets(expRows[i]);
            actRows[i] = stripEdgeBrackets(actRows[i]);
        }
        Arrays.sort(expRows);
        Arrays.sort(actRows);
        for (int i = 0; i < expRows.length; i++) {
            if (!expRows[i].equals(actRows[i])) {
                Assert.fail(label + " mismatch at sorted row " + i + ": expected=" + expRows[i] + " actual=" + actRows[i]);
            }
        }
    }

    private static void assertSortedLinesEqual(String label, String expectedCsv, String actualCsv) {
        final String[] expLines = expectedCsv.split("\r\n");
        final String[] actLines = actualCsv.split("\r\n");
        Assert.assertEquals(label + " line count", expLines.length, actLines.length);
        Assert.assertEquals(label + " header", expLines[0], actLines[0]);
        Arrays.sort(expLines, 1, expLines.length);
        Arrays.sort(actLines, 1, actLines.length);
        for (int i = 1; i < expLines.length; i++) {
            if (!expLines[i].equals(actLines[i])) {
                Assert.fail(label + " mismatch at sorted line " + i + ": expected=" + expLines[i] + " actual=" + actLines[i]);
            }
        }
    }

    private static void assertWireEqual(String label, WireResult expected, WireResult actual) {
        Assert.assertEquals(label + " error", expected.error, actual.error);
        Assert.assertEquals(label + " row count", expected.rows.size(), actual.rows.size());
        for (int i = 0, n = expected.rows.size(); i < n; i++) {
            final byte[] expRow = expected.rows.getQuick(i);
            final byte[] actRow = actual.rows.getQuick(i);
            if (!Arrays.equals(expRow, actRow)) {
                Assert.fail(label + " DataRow mismatch at row " + i
                        + "\nexpected len=" + expRow.length
                        + "\nactual   len=" + actRow.length);
            }
        }
    }

    private static void assertWireMultisetEqual(String label, WireResult expected, WireResult actual) {
        Assert.assertEquals(label + " error", expected.error, actual.error);
        final int n = expected.rows.size();
        Assert.assertEquals(label + " row count", n, actual.rows.size());
        final ObjList<byte[]> expSorted = new ObjList<>(n);
        final ObjList<byte[]> actSorted = new ObjList<>(n);
        expSorted.addAll(expected.rows);
        actSorted.addAll(actual.rows);
        expSorted.sort(Arrays::compareUnsigned);
        actSorted.sort(Arrays::compareUnsigned);
        for (int i = 0; i < n; i++) {
            if (!Arrays.equals(expSorted.getQuick(i), actSorted.getQuick(i))) {
                Assert.fail(label + " DataRow mismatch at sorted index " + i);
            }
        }
    }

    private static byte[] cString(String value) {
        final byte[] utf8 = value.getBytes(StandardCharsets.UTF_8);
        final byte[] out = new byte[utf8.length + 1];
        System.arraycopy(utf8, 0, out, 0, utf8.length);
        return out;
    }

    private static void createMultiMorselTable(CairoEngine engine, String tableName, int rowCount) throws Exception {
        executeDdl(engine, "CREATE TABLE " + tableName + " AS ("
                + "SELECT "
                + "x AS id, "
                + "(x % 2 = 0) AS b, "
                + "CASE x % 7 WHEN 0 THEN NULL ELSE (x * 13)::INT END AS k, "
                + "CASE x % 9 WHEN 0 THEN NULL WHEN 1 THEN 9_007_199_254_740_993L ELSE x * 17 END AS v, "
                + "CASE x % 11 WHEN 0 THEN NULL WHEN 1 THEN NaN WHEN 2 THEN -0.0 ELSE (x * 0.25)::DOUBLE END AS d, "
                + "CASE x % 5 WHEN 0 THEN NULL ELSE 'sym_' || (x % 13) END::SYMBOL AS s, "
                + "CASE x % 8 WHEN 0 THEN NULL WHEN 1 THEN '' WHEN 2 THEN 'q\"c,s;\\\\\\n' || x ELSE 'txt_' || x END::VARCHAR AS c, "
                + "CASE x % 6 WHEN 0 THEN NULL ELSE ('11111111-2222-3333-4444-55555555555' || (x % 9))::UUID END AS u, "
                + "timestamp_sequence('2024-01-01T00:00:00.000000Z', 1_000_000L) AS ts "
                + "FROM long_sequence(" + rowCount + ")"
                + ") TIMESTAMP(ts) PARTITION BY HOUR BYPASS WAL");
    }

    private static String encodeUrl(String value) {
        return URLEncoder.encode(value, StandardCharsets.UTF_8).replace("+", "%20");
    }

    private static void executeDdl(CairoEngine engine, String sql) throws Exception {
        try (SqlExecutionContextImpl ctx = new SqlExecutionContextImpl(engine, 4)) {
            ctx.with(AllowAllSecurityContext.INSTANCE, null, null);
            engine.execute(sql, ctx);
        }
    }

    private static String fetchHttp(int port, String pathAndQuery, boolean isGzip) throws IOException {
        final HttpURLConnection conn = (HttpURLConnection) URI.create("http://127.0.0.1:" + port + pathAndQuery).toURL().openConnection();
        conn.setRequestMethod("GET");
        if (isGzip) {
            conn.setRequestProperty("Accept-Encoding", "gzip");
        }
        conn.setConnectTimeout(SOCKET_TIMEOUT_MS);
        conn.setReadTimeout(SOCKET_TIMEOUT_MS);
        try {
            final int status = conn.getResponseCode();
            final InputStream raw = status >= 400 ? conn.getErrorStream() : conn.getInputStream();
            Assert.assertNotNull("null HTTP stream for status " + status, raw);
            if (isGzip && status == 200) {
                Assert.assertEquals("gzip", conn.getHeaderField("Content-Encoding"));
            }
            try (InputStream in = (isGzip && "gzip".equals(conn.getHeaderField("Content-Encoding")))
                    ? new GZIPInputStream(raw)
                    : raw) {
                final ByteArrayOutputStream baos = new ByteArrayOutputStream();
                final byte[] buf = new byte[16 * 1024];
                int n;
                while ((n = in.read(buf)) >= 0) {
                    baos.write(buf, 0, n);
                }
                return baos.toString(StandardCharsets.UTF_8);
            }
        } finally {
            conn.disconnect();
        }
    }

    private static String stripEdgeBrackets(String row) {
        int lo = 0;
        int hi = row.length();
        if (lo < hi && row.charAt(lo) == '[') {
            lo++;
        }
        if (hi > lo && row.charAt(hi - 1) == ']') {
            hi--;
        }
        return row.substring(lo, hi);
    }

    private static void verifyDeferredOpenProtocol(
            CairoEngine engine,
            SqlCompiler compiler,
            SqlExecutionContextImpl ctx,
            String sql,
            int mode,
            long scratch,
            long scratchSize
    ) throws Exception {
        executeDdl(engine, "INSERT INTO wal_gate VALUES ('2024-01-01T00:00:0" + (mode + 1) + ".000000Z')");
        final CompiledQuery cc = compiler.compile(sql, ctx);
        final AtomicReference<TaskWait> pendingWait = new AtomicReference<>();
        final TaskWait.Sink previous = TaskWait.enter(pendingWait::set);
        try (RecordCursorFactory factory = cc.getRecordCursorFactory();
             RecordCursor cursor = factory.getCursor(ctx)) {
            final RecordMetadata meta = factory.getMetadata();
            final ResultBatch rb = ResultBatch.of(cursor);
            Assert.assertNotNull(rb);
            Assert.assertTrue("expected pending open before WAL drain (mode=" + mode + ")", rb.isOpenPending());
            switch (mode) {
                case 0 -> rb.enableParallelCsv(meta, ',', 0, Long.MAX_VALUE);
                case 1 -> {
                    final IntList skew = new IntList();
                    skew.add(4);
                    skew.add(0);
                    skew.add(1);
                    rb.enableParallelJson(meta, skew, skew.size(), true, 0, Long.MAX_VALUE);
                }
                case 2 -> {
                    final BitSet codes = new BitSet();
                    codes.set(0);
                    codes.set(2);
                    rb.enableParallelPg(meta, meta.getColumnCount(), meta.getColumnCount(), codes);
                }
                case 3 -> {
                    rb.enableParallelCsv(meta, ',', 0, Long.MAX_VALUE);
                    rb.disableParallelEncoding();
                }
                default -> Assert.fail("unexpected mode: " + mode);
            }
            Assert.assertFalse("must stay unattached while open is pending (mode=" + mode + ")", rb.isParallelEncodeEnabled());

            TaskWait.enter(previous);
            drainWalQueue(engine);

            Assert.assertEquals(ResultBatch.Status.READY, rb.settleOpenInPlace());
            Assert.assertFalse(rb.isOpenPending());
            if (mode == 3) {
                Assert.assertFalse("disabled pending attach must stay disabled after settle", rb.isParallelEncodeEnabled());
            } else {
                Assert.assertTrue("deferred attach must activate after settle (mode=" + mode + ")", rb.isParallelEncodeEnabled());
            }

            long rows = 0;
            long bytes = 0;
            int encodedBatches = 0;
            while (rb.ensureRows()) {
                if (rb.hasEncodedBlock()) {
                    encodedBatches++;
                    final int rem = rb.remaining();
                    final boolean isSkipComma = mode == 1 && rows == 0;
                    while (true) {
                        bytes += rb.copyEncodedBytes(rem, isSkipComma, scratch, scratchSize);
                        if (rb.isEncodedSliceComplete()) {
                            rows += rb.consumeCompletedEncodedRows();
                            break;
                        }
                    }
                } else {
                    final int rem = rb.remaining();
                    rb.skip(rem);
                    rows += rem;
                }
            }
            Assert.assertEquals(40_000L, rows);
            if (mode == 3) {
                Assert.assertEquals("disabled pending attach must emit 0 encoded blocks", 0, encodedBatches);
            } else {
                Assert.assertTrue("deferred attach must emit encoded blocks (mode=" + mode + ")", encodedBatches > 0);
                Assert.assertTrue("deferred attach must emit bytes (mode=" + mode + ")", bytes > 0);
            }
        } finally {
            TaskWait.enter(previous);
        }
    }

    private static void verifyDirectResultBatchLifecycle(CairoEngine engine) throws Exception {
        final long scratchSize = 256 * 1024;
        final long scratch = Unsafe.malloc(scratchSize, MemoryTag.NATIVE_DEFAULT);
        try (SqlExecutionContextImpl ctx = new SqlExecutionContextImpl(engine, 4);
             SqlCompiler compiler = engine.getSqlCompiler()) {
            ctx.with(AllowAllSecurityContext.INSTANCE, null, null);
            ctx.setQueryEngine(QueryEngine.BATCH);

            // A. Multi-morsel query activates parallel encoding, produces pre-encoded blocks,
            // and survives toTop() re-execution cleanly without leaks.
            final CompiledQuery cc = compiler.compile("SELECT ts, k, v, d, s, c FROM big_life", ctx);
            try (RecordCursorFactory factory = cc.getRecordCursorFactory();
                 RecordCursor cursor = factory.getCursor(ctx)) {
                final RecordMetadata meta = factory.getMetadata();
                final ResultBatch rb = ResultBatch.of(cursor);
                Assert.assertNotNull(rb);
                rb.enableParallelCsv(meta, ',', 0, Long.MAX_VALUE);
                Assert.assertTrue("expected parallel driver encoding enabled on 120k table", rb.isParallelEncodeEnabled());

                long pass1Rows = 0;
                long pass1Bytes = 0;
                int encodedBatches = 0;
                while (rb.ensureRows()) {
                    if (rb.hasEncodedBlock()) {
                        encodedBatches++;
                        final int rem = rb.remaining();
                        while (true) {
                            final int copied = rb.copyEncodedBytes(rem, false, scratch, scratchSize);
                            pass1Bytes += copied;
                            if (rb.isEncodedSliceComplete()) {
                                pass1Rows += rb.consumeCompletedEncodedRows();
                                break;
                            }
                        }
                    } else {
                        final int rem = rb.remaining();
                        rb.skip(rem);
                        pass1Rows += rem;
                    }
                }
                Assert.assertEquals(120_000L, pass1Rows);
                Assert.assertTrue("expected driver-encoded blocks", encodedBatches > 0);
                Assert.assertTrue("expected non-empty encoded bytes", pass1Bytes > 0);

                // toTop() resets the execution cleanly; re-reading produces all 120,000 rows again.
                cursor.toTop();
                long pass2Rows = 0;
                while (cursor.hasNext()) {
                    pass2Rows++;
                }
                Assert.assertEquals(120_000L, pass2Rows);
            }

            // B. Tiny LIMIT skips parallel encoding setup completely.
            final CompiledQuery ccSmall = compiler.compile("SELECT ts, k, v, d, s, c FROM big_life LIMIT 5", ctx);
            try (RecordCursorFactory factory = ccSmall.getRecordCursorFactory();
                 RecordCursor cursor = factory.getCursor(ctx)) {
                final ResultBatch rb = ResultBatch.of(cursor);
                Assert.assertNotNull(rb);
                rb.enableParallelJson(factory.getMetadata(), new IntList(), factory.getMetadata().getColumnCount(), false, 0, Long.MAX_VALUE);
                Assert.assertFalse("tiny LIMIT must skip parallel encoding", rb.isParallelEncodeEnabled());
                long rows = 0;
                while (rb.ensureRows()) {
                    final int rem = rb.remaining();
                    rb.skip(rem);
                    rows += rem;
                }
                Assert.assertEquals(5L, rows);
            }

            // C. Single-driver hint parallel(1) skips parallel encoding setup completely.
            final CompiledQuery ccSingle = compiler.compile("SELECT /*+ parallel(1) */ ts, k, v, d, s, c FROM big_life", ctx);
            try (RecordCursorFactory factory = ccSingle.getRecordCursorFactory();
                 RecordCursor cursor = factory.getCursor(ctx)) {
                final ResultBatch rb = ResultBatch.of(cursor);
                Assert.assertNotNull(rb);
                rb.enableParallelPg(factory.getMetadata(), factory.getMetadata().getColumnCount(), 0, new BitSet());
                Assert.assertFalse("parallel(1) must skip parallel encoding", rb.isParallelEncodeEnabled());
                Assert.assertTrue(rb.ensureRows());
                Assert.assertFalse(rb.hasEncodedBlock());
            }

            // D. Mid-stream circuit-breaker cancellation releases all in-flight encoded blocks cleanly.
            final AtomicBooleanCircuitBreaker cancelBreaker = new AtomicBooleanCircuitBreaker(engine);
            ctx.with(AllowAllSecurityContext.INSTANCE, null, null, -1, cancelBreaker);
            final CompiledQuery ccCancel = compiler.compile("SELECT ts, k, v, d, s, c FROM big_life", ctx);
            try (RecordCursorFactory factory = ccCancel.getRecordCursorFactory();
                 RecordCursor cursor = factory.getCursor(ctx)) {
                final ResultBatch rb = ResultBatch.of(cursor);
                Assert.assertNotNull(rb);
                rb.enableParallelCsv(factory.getMetadata(), ',', 0, Long.MAX_VALUE);
                Assert.assertTrue(rb.isParallelEncodeEnabled());
                // Consume 1 batch, then trip cancellation.
                Assert.assertTrue(rb.ensureRows());
                rb.skip(rb.remaining());
                cancelBreaker.cancel();
                try {
                    while (rb.ensureRows()) {
                        rb.skip(rb.remaining());
                    }
                    Assert.fail("expected queryCancelled()");
                } catch (CairoException e) {
                    Assert.assertTrue("expected cancellation error, got: " + e.getFlyweightMessage(), e.isCancellation());
                }
            }
        } finally {
            Unsafe.free(scratch, scratchSize, MemoryTag.NATIVE_DEFAULT);
        }
    }

    private static final class WireClient implements AutoCloseable {
        final DataInputStream in;
        final OutputStream out;
        final Socket socket;

        WireClient(int port, String engineMode) throws IOException {
            socket = new Socket();
            try {
                socket.connect(new InetSocketAddress("127.0.0.1", port), SOCKET_TIMEOUT_MS);
                socket.setSoTimeout(SOCKET_TIMEOUT_MS);
                in = new DataInputStream(socket.getInputStream());
                out = socket.getOutputStream();
                startup(engineMode);
            } catch (Throwable t) {
                socket.close();
                throw t;
            }
        }

        @Override
        public void close() throws IOException {
            socket.close();
        }

        WireResult extendedQuery(String sql, short[] resultFormats, int maxRows) throws IOException {
            return extendedQueryVaryingMaxRows(sql, resultFormats, new int[]{maxRows});
        }

        WireResult extendedQueryVaryingMaxRows(String sql, short[] resultFormats, int[] maxRowsSchedule) throws IOException {
            final byte[] sqlBytes = cString(sql);
            final ByteBuffer parse = ByteBuffer.allocate(1 + sqlBytes.length + Short.BYTES);
            parse.put((byte) 0);
            parse.put(sqlBytes);
            parse.putShort((short) 0);
            send('P', parse);

            final ByteBuffer bind = ByteBuffer.allocate(1 + 1 + Short.BYTES + Short.BYTES + Short.BYTES + resultFormats.length * Short.BYTES);
            bind.put((byte) 0);
            bind.put((byte) 0);
            bind.putShort((short) 0);
            bind.putShort((short) 0);
            bind.putShort((short) resultFormats.length);
            for (short fmt : resultFormats) {
                bind.putShort(fmt);
            }
            send('B', bind);

            final WireResult result = new WireResult();
            int step = 0;
            while (true) {
                final int maxRows = maxRowsSchedule[Math.min(step, maxRowsSchedule.length - 1)];
                step++;
                final ByteBuffer exec = ByteBuffer.allocate(1 + Integer.BYTES);
                exec.put((byte) 0);
                exec.putInt(maxRows);
                send('E', exec);
                send('S', ByteBuffer.allocate(0));

                final boolean isSuspended = readMessages(result);
                if (!isSuspended || maxRows <= 0 || result.error != null) {
                    return result;
                }
            }
        }

        void send(char type, ByteBuffer body) throws IOException {
            final int len = body.position();
            final ByteBuffer msg = ByteBuffer.allocate(len + 5);
            msg.put((byte) type);
            msg.putInt(len + 4);
            msg.put(body.array(), 0, len);
            out.write(msg.array(), 0, msg.position());
            out.flush();
        }

        WireResult simpleQuery(String sql) throws IOException {
            final byte[] sqlBytes = cString(sql);
            final ByteBuffer body = ByteBuffer.allocate(sqlBytes.length);
            body.put(sqlBytes);
            send('Q', body);
            final WireResult result = new WireResult();
            readMessages(result);
            return result;
        }

        private static String extractErrorMessage(byte[] body) {
            final ByteArrayOutputStream msg = new ByteArrayOutputStream();
            int i = 0;
            while (i < body.length && body[i] != 0) {
                final byte field = body[i++];
                final int start = i;
                while (i < body.length && body[i] != 0) {
                    i++;
                }
                if (field == 'M' || field == 'P') {
                    msg.write(field);
                    msg.write(':');
                    msg.write(body, start, i - start);
                    msg.write('|');
                }
                if (i < body.length) {
                    i++;
                }
            }
            return msg.toString(StandardCharsets.UTF_8);
        }

        private byte[] readMessage(byte[] typeOut) throws IOException {
            typeOut[0] = in.readByte();
            final int len = in.readInt();
            Assert.assertTrue("invalid PG message length: " + len, len >= 4 && len <= 4 * 1024 * 1024);
            final byte[] body = new byte[len - 4];
            in.readFully(body);
            return body;
        }

        private boolean readMessages(WireResult outResult) throws IOException {
            final byte[] type = new byte[1];
            boolean isSuspended = false;
            while (true) {
                final byte[] body = readMessage(type);
                switch (type[0]) {
                    case 'D' -> outResult.rows.add(body);
                    case 's' -> isSuspended = true;
                    case 'E' -> outResult.error = extractErrorMessage(body);
                    case 'Z' -> {
                        return isSuspended;
                    }
                    default -> {
                    }
                }
            }
        }

        private void startup(String engineMode) throws IOException {
            final byte[] user = cString("user");
            final byte[] userVal = cString("admin");
            final byte[] db = cString("database");
            final byte[] dbVal = cString("qdb");
            final byte[] opt = cString("options");
            final byte[] optVal = cString("-cquery_engine=" + engineMode);
            final int len = 4 + 4 + user.length + userVal.length + db.length + dbVal.length + opt.length + optVal.length + 1;
            final ByteBuffer msg = ByteBuffer.allocate(len);
            msg.putInt(len);
            msg.putInt(PROTOCOL_VERSION_3_0);
            msg.put(user).put(userVal).put(db).put(dbVal).put(opt).put(optVal).put((byte) 0);
            out.write(msg.array(), 0, msg.position());
            out.flush();

            final byte[] type = new byte[1];
            while (true) {
                final byte[] body;
                try {
                    body = readMessage(type);
                } catch (EOFException e) {
                    throw new IOException("server closed during startup", e);
                }
                if (type[0] == 'R') {
                    final int code = ByteBuffer.wrap(body).getInt();
                    if (code == 3) {
                        final ByteBuffer pwd = ByteBuffer.allocate(16);
                        pwd.put(cString("quest"));
                        send('p', pwd);
                    }
                } else if (type[0] == 'Z') {
                    return;
                } else if (type[0] == 'E') {
                    Assert.fail("PG startup failed: " + new String(body, StandardCharsets.UTF_8));
                }
            }
        }
    }

    private static final class WireResult {
        final ObjList<byte[]> rows = new ObjList<>();
        String error;
    }
}
