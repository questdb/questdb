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

import io.questdb.cutlass.http.client.HttpClient;
import io.questdb.griffin.QueryEngine;
import io.questdb.std.ObjList;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.io.ByteArrayOutputStream;
import java.io.InputStream;
import java.net.HttpURLConnection;
import java.net.URI;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.util.zip.GZIPInputStream;

/**
 * Verifies exact HTTP JSON (/exec) and CSV (/exp) byte parity between BATCH native encoding
 * and LEGACY encoding under tight send buffers, send fragmentation, escaping edge cases,
 * query parameters (nm, count, quoteLargeNum, limit, custom delimiter), oversized single rows,
 * and mid-stream row errors.
 */
public class BatchHttpProtocolEncoderTest extends AbstractCairoTest {

    private static final String FIXTURE_DDL = """
            CREATE TABLE http_all AS (
                SELECT
                    x AS id,
                    (x % 2 = 0) AS b,
                    (x % 127)::BYTE AS v_byte,
                    (x * 7)::SHORT AS v_short,
                    CASE x % 5 WHEN 0 THEN NULL WHEN 1 THEN '"' WHEN 2 THEN '\\' ELSE 'Z' END::CHAR AS v_char,
                    CASE x % 5 WHEN 0 THEN NULL ELSE (x * 13)::INT END AS v_int,
                    CASE x % 5 WHEN 0 THEN NULL WHEN 1 THEN 9_007_199_254_740_993L ELSE x * 17 END AS v_long,
                    CASE x % 6 WHEN 0 THEN NULL WHEN 1 THEN NaN::FLOAT WHEN 2 THEN 'Infinity'::FLOAT ELSE (x * 0.5)::FLOAT END AS v_flt,
                    CASE x % 6 WHEN 0 THEN NULL WHEN 1 THEN NaN WHEN 2 THEN -0.0 ELSE x * 0.25 END AS v_dbl,
                    CASE x % 5 WHEN 0 THEN NULL WHEN 1 THEN (-86_400_000L * 400)::DATE ELSE (x * 86_400_000L)::DATE END AS v_date,
                    CASE x % 5 WHEN 0 THEN NULL ELSE timestamp_sequence('1969-12-31T23:59:55.123456Z', 1_500_000L) END::TIMESTAMP_NS AS v_ts_ns,
                    CASE x % 5 WHEN 0 THEN NULL ELSE 'sym_' || (x % 7) END::SYMBOL AS s_sym,
                    CASE x % 7
                        WHEN 0 THEN NULL
                        WHEN 1 THEN ''
                        WHEN 2 THEN 'quote"comma,semi;slash\\\\tab\\tcr\\rnl\\n'
                        WHEN 3 THEN 'utf8_\\u017elu\\u0165_long_escaped_"' || x
                        WHEN 4 THEN lpad('', 600, 'B')
                        ELSE 'plain_ascii_value_' || x
                    END::VARCHAR AS s_var,
                    CASE x % 5 WHEN 0 THEN NULL WHEN 1 THEN 'str"quote\\nline' WHEN 4 THEN lpad('', 600, 'C') ELSE 'str_\\u00e9_' || x END::STRING AS s_str,
                    CASE x % 5 WHEN 0 THEN NULL ELSE ('11111111-2222-3333-4444-55555555555' || (x % 9))::UUID END AS v_uuid,
                    CASE x % 5 WHEN 0 THEN NULL ELSE ('10.1.2.' || (x % 250))::IPV4 END AS v_ipv4,
                    ('0x0' || (x % 9))::LONG256 AS v_l256,
                    'sp052w92'::GEOHASH(8c) AS v_geo,
                    CASE x % 5 WHEN 0 THEN NULL ELSE (x % 9)::DECIMAL(2, 1) END AS d8,
                    (x % 90)::DECIMAL(4, 2) AS d16,
                    x::DECIMAL(9, 3) AS d32,
                    CASE x % 5 WHEN 0 THEN NULL ELSE (x * 11)::DECIMAL(18, 4) END AS d64,
                    (x * 13)::DECIMAL(30, 5) AS d128,
                    (x * 17)::DECIMAL(60, 6) AS d256,
                    ARRAY[x::DOUBLE, 1.5] AS arr,
                    timestamp_sequence('2024-01-01T00:00:00.000000Z', 1_000_000L) AS ts
                FROM long_sequence(80)
            ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""";

    @Test
    public void testHttpCsvExportFlushedBatchFollowedByOversizedRow() throws Exception {
        final ObjList<String> legacyResponses = new ObjList<>();
        final ObjList<String> batchResponses = new ObjList<>();

        collectCsvOversizedAfterFlush(QueryEngine.LEGACY, legacyResponses);
        collectCsvOversizedAfterFlush(QueryEngine.BATCH, batchResponses);

        Assert.assertEquals(legacyResponses.size(), batchResponses.size());
        for (int i = 0, n = legacyResponses.size(); i < n; i++) {
            TestUtils.assertEquals("CSV oversized-after-flush case " + i, legacyResponses.getQuick(i), batchResponses.getQuick(i));
        }
    }

    @Test
    public void testHttpCsvExportParityWithTightBufferAndOptions() throws Exception {
        final ObjList<String> legacyResponses = new ObjList<>();
        final ObjList<String> batchResponses = new ObjList<>();

        collectCsvResponses(QueryEngine.LEGACY, legacyResponses);
        collectCsvResponses(QueryEngine.BATCH, batchResponses);

        Assert.assertEquals(legacyResponses.size(), batchResponses.size());
        for (int i = 0, n = legacyResponses.size(); i < n; i++) {
            TestUtils.assertEquals("CSV case " + i, legacyResponses.getQuick(i), batchResponses.getQuick(i));
        }
    }

    @Test
    public void testHttpGzipAndSkewedColsParity() throws Exception {
        final ObjList<String> legacyResponses = new ObjList<>();
        final ObjList<String> batchResponses = new ObjList<>();

        collectGzipAndSkewedResponses(QueryEngine.LEGACY, legacyResponses);
        collectGzipAndSkewedResponses(QueryEngine.BATCH, batchResponses);

        Assert.assertEquals(legacyResponses.size(), batchResponses.size());
        for (int i = 0, n = legacyResponses.size(); i < n; i++) {
            TestUtils.assertEquals("gzip/cols case " + i, legacyResponses.getQuick(i), batchResponses.getQuick(i));
        }
    }

    @Test
    public void testHttpJsonExecParityWithTightBufferAndOptions() throws Exception {
        final ObjList<String> legacyResponses = new ObjList<>();
        final ObjList<String> batchResponses = new ObjList<>();

        collectJsonResponses(QueryEngine.LEGACY, legacyResponses);
        collectJsonResponses(QueryEngine.BATCH, batchResponses);

        Assert.assertEquals(legacyResponses.size(), batchResponses.size());
        for (int i = 0, n = legacyResponses.size(); i < n; i++) {
            TestUtils.assertEquals("JSON case " + i, legacyResponses.getQuick(i), batchResponses.getQuick(i));
        }
    }

    private void collectCsvOversizedAfterFlush(QueryEngine engineMode, ObjList<String> out) throws Exception {
        // Send buffer is 1024B: rows 1..30 encode and flush cleanly in batch chunks (~40B/row),
        // then row 31 spans ~1350B across 3 columns (each < 1024B so Java streams it column by column,
        // while the combined row exceeds 1024B and forces native BufferFull -> fallback),
        // followed by rows 32..60 back on the batch path.
        getSimpleTester()
                .withQueryEngine(engineMode)
                .withSendBufferSize(1024)
                .withForceSendFragmentationChunkSize(128)
                .run((HttpQueryTestBuilder.HttpClientCode) (engine, ctx) -> {
                    engine.execute("DROP TABLE IF EXISTS csv_over", ctx);
                    engine.execute("""
                            CREATE TABLE csv_over AS (
                                SELECT
                                    x AS id,
                                    CASE WHEN x = 31 THEN lpad('', 450, 'A') ELSE 'a_' || x END::VARCHAR AS c1,
                                    CASE WHEN x = 31 THEN lpad('', 450, 'B') ELSE 'b_' || x END::VARCHAR AS c2,
                                    CASE WHEN x = 31 THEN lpad('', 450, 'C') ELSE 'c_' || x END::VARCHAR AS c3,
                                    timestamp_sequence('2024-01-01T00:00:00.000000Z', 1_000_000L) AS ts
                                FROM long_sequence(60)
                            ) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL""", ctx);
                    try (TestHttpClient client = new TestHttpClient()) {
                        client.setKeepConnection(true);
                        out.add(fetchExp(client, "SELECT id, c1, c2, c3, ts FROM csv_over", null, null, null));
                        out.add(fetchExp(client, "SELECT id, c1, c2, c3, ts FROM csv_over", ";", "true", null));
                    }
                });
    }

    private void collectCsvResponses(QueryEngine engineMode, ObjList<String> out) throws Exception {
        getSimpleTester()
                .withQueryEngine(engineMode)
                .withSendBufferSize(1024)
                .withForceSendFragmentationChunkSize(128)
                .run((HttpQueryTestBuilder.HttpClientCode) (engine, ctx) -> {
                    engine.execute("DROP TABLE IF EXISTS http_all", ctx);
                    engine.execute(FIXTURE_DDL, ctx);
                    try (TestHttpClient client = new TestHttpClient()) {
                        client.setKeepConnection(true);
                        out.add(fetchExp(client, "SELECT * FROM http_all", null, null, null));
                        out.add(fetchExp(client, "SELECT id, s_var, s_str, s_sym, ts FROM http_all WHERE id % 2 = 0", ";", null, null));
                        out.add(fetchExp(client, "SELECT id, v_int, v_dbl, s_var, ts FROM http_all", null, "true", "5,35"));
                        out.add(fetchExp(client, "SELECT id, s_var FROM http_all WHERE id < 0", null, null, null));
                        out.add(fetchExp(client, "SELECT id, 'slice_' || s_var AS sv, s_sym, ts FROM http_all", null, null, null));
                    }
                });
    }

    private void collectGzipAndSkewedResponses(QueryEngine engineMode, ObjList<String> out) throws Exception {
        getSimpleTester()
                .withHttpServerConfigBuilder(new HttpServerConfigurationBuilder().withAllowDeflateBeforeSend(true))
                .withQueryEngine(engineMode)
                .withSendBufferSize(1024)
                .withForceSendFragmentationChunkSize(128)
                .run((HttpQueryTestBuilder.HttpClientCode) (engine, ctx) -> {
                    engine.execute("DROP TABLE IF EXISTS http_all", ctx);
                    engine.execute(FIXTURE_DDL, ctx);
                    try (TestHttpClient client = new TestHttpClient()) {
                        client.setKeepConnection(true);
                        // Skewed cols= projection omitting SYMBOL column s_sym and reordering/duplicating columns.
                        out.add(fetchExecWithCols(client, "SELECT id, s_sym, s_var, v_int, ts FROM http_all", "id,s_var,ts"));
                        out.add(fetchExecWithCols(client, "SELECT id, s_sym, s_var, v_int, ts FROM http_all", "ts,id,id,v_int"));
                        out.add(fetchExecWithCols(client, "SELECT id, s_sym, s_var, v_int, ts FROM http_all", "s_sym,id,s_var"));
                    }
                    // Gzip-compressed /exec JSON and /exp CSV responses.
                    out.add(fetchGzip("/exec?query=" + encodeUrl("SELECT id, v_int, v_dbl, s_sym, s_var, ts FROM http_all")));
                    out.add(fetchGzip("/exec?cols=ts,id,s_var&query=" + encodeUrl("SELECT id, s_sym, s_var, ts FROM http_all")));
                    out.add(fetchGzip("/exp?fmt=csv&query=" + encodeUrl("SELECT id, v_int, v_dbl, s_sym, s_var, ts FROM http_all")));
                });
    }

    private void collectJsonResponses(QueryEngine engineMode, ObjList<String> out) throws Exception {
        getSimpleTester()
                .withQueryEngine(engineMode)
                .withSendBufferSize(1024)
                .withForceSendFragmentationChunkSize(128)
                .run((HttpQueryTestBuilder.HttpClientCode) (engine, ctx) -> {
                    engine.execute("DROP TABLE IF EXISTS http_all", ctx);
                    engine.execute(FIXTURE_DDL, ctx);
                    try (TestHttpClient client = new TestHttpClient()) {
                        client.setKeepConnection(true);
                        out.add(fetchExec(client, "SELECT * FROM http_all", null, null, null, null));
                        out.add(fetchExec(client, "SELECT id, v_long, s_var, s_str, s_sym, ts FROM http_all", "true", "true", "true", "5,40"));
                        out.add(fetchExec(client, "SELECT id, v_dbl, s_var, ts FROM http_all WHERE id % 3 <> 1", null, "true", null, "-15"));
                        out.add(fetchExec(client, "SELECT id, 'slice_' || s_var AS sv, v_int, ts FROM http_all", null, null, null, null));
                        out.add(fetchExec(client, "SELECT * FROM http_all WHERE id < 0", null, "true", null, null));
                        // Mid-stream row error in /exec JSON.
                        out.add(fetchExec(client, "SELECT id, (10::DECIMAL(10, 0) / (id - 25)::DECIMAL(10, 0)) AS q FROM http_all", null, null, null, null));
                    }
                });
    }

    private static String encodeUrl(String value) {
        return URLEncoder.encode(value, StandardCharsets.UTF_8).replace("+", "%20");
    }

    private static String fetchExec(
            TestHttpClient client,
            String sql,
            String nm,
            String count,
            String quoteLargeNum,
            String limit
    ) {
        final HttpClient.Request req = client.getHttpClient().newRequest("127.0.0.1", 9001);
        req.GET().url("/exec").query("query", sql);
        if (nm != null) {
            req.query("nm", nm);
        }
        if (count != null) {
            req.query("count", count);
        }
        if (quoteLargeNum != null) {
            req.query("quoteLargeNum", quoteLargeNum);
        }
        if (limit != null) {
            req.query("limit", limit);
        }
        client.reqToSink(req, client.sink, null, null, null, null);
        return client.sink.toString();
    }

    private static String fetchExecWithCols(TestHttpClient client, String sql, String cols) {
        final HttpClient.Request req = client.getHttpClient().newRequest("127.0.0.1", 9001);
        req.GET().url("/exec").query("query", sql).query("cols", cols);
        client.reqToSink(req, client.sink, null, null, null, null);
        return client.sink.toString();
    }

    private static String fetchGzip(String pathAndQuery) throws Exception {
        final HttpURLConnection conn = (HttpURLConnection) URI.create("http://127.0.0.1:9001" + pathAndQuery).toURL().openConnection();
        conn.setRequestMethod("GET");
        conn.setRequestProperty("Accept-Encoding", "gzip");
        conn.setConnectTimeout(10_000);
        conn.setReadTimeout(10_000);
        try {
            Assert.assertEquals(200, conn.getResponseCode());
            Assert.assertEquals("gzip", conn.getHeaderField("Content-Encoding"));
            try (InputStream gzip = new GZIPInputStream(conn.getInputStream())) {
                final ByteArrayOutputStream baos = new ByteArrayOutputStream();
                final byte[] buf = new byte[4096];
                int n;
                while ((n = gzip.read(buf)) >= 0) {
                    baos.write(buf, 0, n);
                }
                return baos.toString(StandardCharsets.UTF_8);
            }
        } finally {
            conn.disconnect();
        }
    }

    private static String fetchExp(
            TestHttpClient client,
            String sql,
            String delimiter,
            String nm,
            String limit
    ) {
        final HttpClient.Request req = client.getHttpClient().newRequest("127.0.0.1", 9001);
        req.GET().url("/exp").query("query", sql).query("fmt", "csv");
        if (delimiter != null) {
            req.query("delimiter", delimiter);
        }
        if (nm != null) {
            req.query("nm", nm);
        }
        if (limit != null) {
            req.query("limit", limit);
        }
        client.reqToSink(req, client.sink, null, null, null, null);
        return client.sink.toString();
    }
}
