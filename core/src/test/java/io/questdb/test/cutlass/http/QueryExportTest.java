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

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.read.ScanReadMode;
import io.questdb.cutlass.http.client.HttpClient;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.table.parquet.PartitionDescriptor;
import io.questdb.griffin.engine.table.parquet.PartitionEncoder;
import io.questdb.std.Files;
import io.questdb.std.Rnd;
import io.questdb.std.str.DirectUtf8Sink;
import io.questdb.std.str.Path;
import io.questdb.std.str.Utf8Sequence;
import io.questdb.std.str.Utf8StringSink;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Test;

public class QueryExportTest extends AbstractCairoTest {

    @Test
    public void testCsvExportFuzz() throws Exception {
        Rnd rnd = TestUtils.generateRandom(LOG);
        getSimpleTester()
                .withForceRecvFragmentationChunkSize(Math.max(1, rnd.nextInt(1024)))
                .withForceSendFragmentationChunkSize(Math.max(1, rnd.nextInt(1024)))
                .withSendBufferSize(Math.max(1024, rnd.nextInt(4099)))
                .run((HttpQueryTestBuilder.HttpClientCode) (engine, sqlExecutionContext) -> {
                            engine.execute("""
                                    create table xyz as (select
                                        rnd_int() a,
                                        rnd_double() b,
                                        timestamp_sequence(0,1000) ts
                                        from long_sequence(1000)
                                    ) timestamp(ts) partition by hour""");

                            var requestResponse = new Object[][]{
                                    {"select count() from xyz", """
                                        "count"\r
                                        1000\r
                                        """},
                                    {"select a from xyz limit 1", """
                                        "a"\r
                                        -1148479920\r
                                        """},
                                    {"select b from xyz limit 5", """
                                         "b"\r
                                         0.8043224099968393\r
                                         0.08486964232560668\r
                                         0.0843832076262595\r
                                         0.6508594025855301\r
                                         0.7905675319675964\r
                                         """},
                                    {"select ts, b from xyz limit 15", """
                                        "ts","b"\r
                                        "1970-01-01T00:00:00.000000Z",0.8043224099968393\r
                                        "1970-01-01T00:00:00.001000Z",0.08486964232560668\r
                                        "1970-01-01T00:00:00.002000Z",0.0843832076262595\r
                                        "1970-01-01T00:00:00.003000Z",0.6508594025855301\r
                                        "1970-01-01T00:00:00.004000Z",0.7905675319675964\r
                                        "1970-01-01T00:00:00.005000Z",0.22452340856088226\r
                                        "1970-01-01T00:00:00.006000Z",0.3491070363730514\r
                                        "1970-01-01T00:00:00.007000Z",0.7611029514995744\r
                                        "1970-01-01T00:00:00.008000Z",0.4217768841969397\r
                                        "1970-01-01T00:00:00.009000Z",0.0367581207471136\r
                                        "1970-01-01T00:00:00.010000Z",0.6276954028373309\r
                                        "1970-01-01T00:00:00.011000Z",0.6778564558839208\r
                                        "1970-01-01T00:00:00.012000Z",0.8756771741121929\r
                                        "1970-01-01T00:00:00.013000Z",0.8799634725391621\r
                                        "1970-01-01T00:00:00.014000Z",0.5249321062686694\r
                                        """},
                                    {"select a, z from xyz", """
                                        {"query":"select a, z from xyz","error":"Invalid column: z","position":10}"""},
                                    {"create table abc(x int)", """
                                        {"query":"create table abc(x int)","error":"/exp endpoint only accepts SELECT","position":0}"""},
                                    {"select \"µ\" from xyz", """
                                        {"query":"select \\"µ\\" from xyz","error":"Invalid column: µ","position":7}"""},
                                    {new Utf8StringSink().put("select").putAny((byte) 0xC3).putAny((byte) 0x28), """
                                        {"query":"select","error":"Bad UTF8 encoding in query text","position":0}"""},
                                    {"", """
                                        {"query":"","error":"No query text","position":0}"""}
                            };

                            var candidateCount = requestResponse.length;
                            String[] hostnames = {"localhost", "127.0.0.1"};
                            int hostnameIndex = 0;
                            try (TestHttpClient testHttpClient = new TestHttpClient()) {
                                testHttpClient.setKeepConnection(true);
                                for (int i = 0; i < 100; i++) {
                                    int index = rnd.nextInt(candidateCount);
                                    if (rnd.nextInt(100) < 5) {
                                        hostnameIndex = 1 - hostnameIndex;
                                    }
                                    String expectedResponse = requestResponse[index][1].toString();
                                    HttpClient.Request req = testHttpClient.getHttpClient().newRequest(hostnames[hostnameIndex], 9001);
                                    req.GET().url("/exp");
                                    if (requestResponse[index][0] instanceof Utf8Sequence sql) {
                                        req.query("query", sql);
                                    } else {
                                        req.query("query", requestResponse[index][0].toString());
                                    }
                                    req.query("fmt", "csv");
                                    testHttpClient.reqToSink(req, testHttpClient.sink, null, null, null, null);
                                    TestUtils.assertEquals(expectedResponse, testHttpClient.sink);
                                }
                            }
                        }
                );
    }

    @Test
    public void testExportParquetFuzzDisabled() throws Exception {
        Rnd rnd = TestUtils.generateRandom(LOG);
        getSimpleTester()
                .withForceRecvFragmentationChunkSize(Math.max(1, rnd.nextInt(1024)))
                .withForceSendFragmentationChunkSize(Math.max(1, rnd.nextInt(1024)))
                // send buffer has to be large enough for the error message and the http header (maybe we should truncate the message if it doesn't fit?)
                .withSendBufferSize(Math.max(1024, rnd.nextInt(4099)))
                .run((HttpQueryTestBuilder.HttpClientCode) (engine, sqlExecutionContext) -> {
                            engine.execute("""
                                    create table xyz as (select
                                        rnd_int() a,
                                        rnd_double() b,
                                        timestamp_sequence(0,1000) ts
                                        from long_sequence(1000)
                                    ) timestamp(ts) partition by hour""");

                            var requestResponse = new Object[][]{
                                    {"create table abc (ts TIMESTAMP)", """
                                        {"query":"create table abc (ts TIMESTAMP)","error":"/exp endpoint only accepts SELECT","position":0}"""}
                            };

                            var candidateCount = requestResponse.length;
                            try (TestHttpClient testHttpClient = new TestHttpClient()) {
                                testHttpClient.setKeepConnection(true);
                                for (int i = 0; i < 100; i++) {
                                    int index = rnd.nextInt(candidateCount);
                                    CharSequence expectedResponse = requestResponse[index][1].toString();
                                    HttpClient.Request req = testHttpClient.getHttpClient().newRequest("127.0.0.1", 9001);
                                    req.GET().url("/exp");

                                    if (requestResponse[index][0] instanceof Utf8Sequence sql) {
                                        req.query("query", sql);
                                    } else {
                                        req.query("query", requestResponse[index][0].toString());
                                    }

                                    req.query("fmt", "parquet");
                                    testHttpClient.reqToSink(req, testHttpClient.sink, null, null, null, null);
                                    TestUtils.assertEquals(expectedResponse, testHttpClient.sink);
                                }
                            }
                        }
                );
    }

    @Test
    public void testReadParquetSchemaChangeRecompilesOverHttpExecAndExp() throws Exception {
        for (ScanReadMode readMode : new ScanReadMode[]{ScanReadMode.IO, ScanReadMode.DIRECT_IO}) {
            new HttpQueryTestBuilder()
                    .withTempFolder(root)
                    .withWorkerCount(1)
                    .withHttpServerConfigBuilder(new HttpServerConfigurationBuilder())
                    .withTelemetry(false)
                    .withBatchReadMode(readMode)
                    .withCopyExportRoot(root + "/export")
                    .withCopyInputRoot(root)
                    .run((HttpQueryTestBuilder.HttpClientCode) (engine, sqlExecutionContext) -> {
                        final String suffix = readMode.getName();
                        final String tableX = "x_" + suffix;
                        final String tableY = "y_" + suffix;
                        engine.execute("CREATE TABLE " + tableX + " AS (SELECT 1 id_x, timestamp_sequence(0, 10_000) AS ts FROM long_sequence(1))", sqlExecutionContext);
                        engine.execute("CREATE TABLE " + tableY + " AS (SELECT 2 id_y, 'foobar' str, timestamp_sequence(1, 10_000) AS ts FROM long_sequence(1))", sqlExecutionContext);

                        final String fileName = "http_recomp_" + suffix + ".parquet";
                        final String starSql = "SELECT * FROM read_parquet('" + fileName + "')";
                        final String colSql = "SELECT id_x FROM read_parquet('" + fileName + "')";
                        try (
                                Path path = new Path().of(root).concat(fileName);
                                PartitionDescriptor descriptor = new PartitionDescriptor();
                                TableReader readerX = engine.getReader(tableX);
                                TableReader readerY = engine.getReader(tableY);
                                TestHttpClient httpClient = new TestHttpClient();
                                DirectUtf8Sink binarySink = new DirectUtf8Sink(4096)
                        ) {
                            httpClient.setKeepConnection(true);
                            path.$();

                            // Helper state: write schema X.
                            PartitionEncoder.populateFromTableReader(readerX, descriptor, 0);
                            PartitionEncoder.encode(descriptor, path);

                            // 1. HTTP /exec: warm select cache with SELECT * and SELECT id_x.
                            HttpClient.Request req = httpClient.getHttpClient().newRequest("127.0.0.1", 9001);
                            req.GET().url("/exec").query("query", starSql);
                            Assert.assertEquals("200", httpClient.reqToSink(req, httpClient.sink, null, null, null, null));
                            TestUtils.assertEquals(
                                    "{\"query\":\"" + starSql + "\",\"columns\":[{\"name\":\"id_x\",\"type\":\"INT\"},{\"name\":\"ts\",\"type\":\"TIMESTAMP\"}],\"timestamp\":-1,\"dataset\":[[1,\"1970-01-01T00:00:00.000000Z\"]],\"count\":1}",
                                    httpClient.sink
                            );

                            req = httpClient.getHttpClient().newRequest("127.0.0.1", 9001);
                            req.GET().url("/exec").query("query", colSql);
                            Assert.assertEquals("200", httpClient.reqToSink(req, httpClient.sink, null, null, null, null));
                            TestUtils.assertEquals(
                                    "{\"query\":\"" + colSql + "\",\"columns\":[{\"name\":\"id_x\",\"type\":\"INT\"}],\"timestamp\":-1,\"dataset\":[[1]],\"count\":1}",
                                    httpClient.sink
                            );

                            // Replace file with schema Y (id_y, str, ts).
                            engine.getConfiguration().getFilesFacade().remove(path.$());
                            PartitionEncoder.populateFromTableReader(readerY, descriptor, 0);
                            PartitionEncoder.encode(descriptor, path);

                            // Cached /exec SELECT * must recompile cleanly and return HTTP 200 with schema Y.
                            req = httpClient.getHttpClient().newRequest("127.0.0.1", 9001);
                            req.GET().url("/exec").query("query", starSql);
                            Assert.assertEquals("200", httpClient.reqToSink(req, httpClient.sink, null, null, null, null));
                            TestUtils.assertEquals(
                                    "{\"query\":\"" + starSql + "\",\"columns\":[{\"name\":\"id_y\",\"type\":\"INT\"},{\"name\":\"str\",\"type\":\"STRING\"},{\"name\":\"ts\",\"type\":\"TIMESTAMP\"}],\"timestamp\":-1,\"dataset\":[[2,\"foobar\",\"1970-01-01T00:00:00.000001Z\"]],\"count\":1}",
                                    httpClient.sink
                            );

                            // Cached /exec SELECT id_x must recompile and report HTTP 400 Invalid column (not HTTP 500).
                            req = httpClient.getHttpClient().newRequest("127.0.0.1", 9001);
                            req.GET().url("/exec").query("query", colSql);
                            Assert.assertEquals("400", httpClient.reqToSink(req, httpClient.sink, null, null, null, null));
                            TestUtils.assertContains(httpClient.sink.toString(), "Invalid column: id_x");

                            // 2. HTTP /exp CSV: restore X, warm cache, swap to Y, assert recompile succeeds.
                            engine.getConfiguration().getFilesFacade().remove(path.$());
                            PartitionEncoder.populateFromTableReader(readerX, descriptor, 0);
                            PartitionEncoder.encode(descriptor, path);

                            req = httpClient.getHttpClient().newRequest("127.0.0.1", 9001);
                            req.GET().url("/exp").query("fmt", "csv").query("query", starSql);
                            Assert.assertEquals("200", httpClient.reqToSink(req, httpClient.sink, null, null, null, null));
                            TestUtils.assertEquals("\"id_x\",\"ts\"\r\n1,\"1970-01-01T00:00:00.000000Z\"\r\n", httpClient.sink);

                            req = httpClient.getHttpClient().newRequest("127.0.0.1", 9001);
                            req.GET().url("/exp").query("fmt", "csv").query("query", colSql);
                            Assert.assertEquals("200", httpClient.reqToSink(req, httpClient.sink, null, null, null, null));
                            TestUtils.assertEquals("\"id_x\"\r\n1\r\n", httpClient.sink);

                            engine.getConfiguration().getFilesFacade().remove(path.$());
                            PartitionEncoder.populateFromTableReader(readerY, descriptor, 0);
                            PartitionEncoder.encode(descriptor, path);

                            req = httpClient.getHttpClient().newRequest("127.0.0.1", 9001);
                            req.GET().url("/exp").query("fmt", "csv").query("query", starSql);
                            Assert.assertEquals("200", httpClient.reqToSink(req, httpClient.sink, null, null, null, null));
                            TestUtils.assertEquals("\"id_y\",\"str\",\"ts\"\r\n2,\"foobar\",\"1970-01-01T00:00:00.000001Z\"\r\n", httpClient.sink);

                            req = httpClient.getHttpClient().newRequest("127.0.0.1", 9001);
                            req.GET().url("/exp").query("fmt", "csv").query("query", colSql);
                            Assert.assertEquals("400", httpClient.reqToSink(req, httpClient.sink, null, null, null, null));
                            TestUtils.assertContains(httpClient.sink.toString(), "Invalid column: id_x");

                            // 2b. HTTP /exp CSV with limit=0: must still settle pending open BEFORE HTTP 200
                            // so schema changes recompile to the new CSV header and deleted files return HTTP 400.
                            engine.getConfiguration().getFilesFacade().remove(path.$());
                            PartitionEncoder.populateFromTableReader(readerX, descriptor, 0);
                            PartitionEncoder.encode(descriptor, path);

                            req = httpClient.getHttpClient().newRequest("127.0.0.1", 9001);
                            req.GET().url("/exp").query("fmt", "csv").query("limit", "0").query("query", starSql);
                            Assert.assertEquals("200", httpClient.reqToSink(req, httpClient.sink, null, null, null, null));
                            TestUtils.assertEquals("\"id_x\",\"ts\"\r\n", httpClient.sink);

                            engine.getConfiguration().getFilesFacade().remove(path.$());
                            PartitionEncoder.populateFromTableReader(readerY, descriptor, 0);
                            PartitionEncoder.encode(descriptor, path);

                            req = httpClient.getHttpClient().newRequest("127.0.0.1", 9001);
                            req.GET().url("/exp").query("fmt", "csv").query("limit", "0").query("query", starSql);
                            Assert.assertEquals("200", httpClient.reqToSink(req, httpClient.sink, null, null, null, null));
                            TestUtils.assertEquals("\"id_y\",\"str\",\"ts\"\r\n", httpClient.sink);

                            // Delete the file completely: limit=0 must fail with HTTP 400 before sending headers.
                            engine.getConfiguration().getFilesFacade().remove(path.$());
                            req = httpClient.getHttpClient().newRequest("127.0.0.1", 9001);
                            req.GET().url("/exp").query("fmt", "csv").query("limit", "0").query("query", starSql);
                            Assert.assertEquals("400", httpClient.reqToSink(req, httpClient.sink, null, null, null, null));
                            TestUtils.assertContains(httpClient.sink.toString(), "could not open, file does not exist");

                            // Recreate file so Parquet export loop below can remove/replace it cleanly.
                            PartitionEncoder.populateFromTableReader(readerY, descriptor, 0);
                            PartitionEncoder.encode(descriptor, path);

                            // 3. HTTP /exp Parquet (both default and rmode=nodelay): restore X, warm cache, swap to Y, assert valid Parquet with Y.
                            for (boolean noDelay : new boolean[]{false, true}) {
                                engine.getConfiguration().getFilesFacade().remove(path.$());
                                PartitionEncoder.populateFromTableReader(readerX, descriptor, 0);
                                PartitionEncoder.encode(descriptor, path);

                                req = httpClient.getHttpClient().newRequest("127.0.0.1", 9001);
                                req.GET().url("/exp").query("fmt", "parquet").query("query", starSql);
                                if (noDelay) {
                                    req.query("rmode", "nodelay");
                                }
                                binarySink.clear();
                                Assert.assertEquals("200", httpClient.reqToSink(req, binarySink, null, null, null, null));
                                assertExportedParquet(
                                        engine,
                                        sqlExecutionContext,
                                        binarySink,
                                        "out_x_" + noDelay + ".parquet",
                                        """
                                                id_x\tts
                                                1\t1970-01-01T00:00:00.000000Z
                                                """
                                );

                                engine.getConfiguration().getFilesFacade().remove(path.$());
                                PartitionEncoder.populateFromTableReader(readerY, descriptor, 0);
                                PartitionEncoder.encode(descriptor, path);

                                req = httpClient.getHttpClient().newRequest("127.0.0.1", 9001);
                                req.GET().url("/exp").query("fmt", "parquet").query("query", starSql);
                                if (noDelay) {
                                    req.query("rmode", "nodelay");
                                }
                                binarySink.clear();
                                Assert.assertEquals("200", httpClient.reqToSink(req, binarySink, null, null, null, null));
                                assertExportedParquet(
                                        engine,
                                        sqlExecutionContext,
                                        binarySink,
                                        "out_y_" + noDelay + ".parquet",
                                        """
                                                id_y\tstr\tts
                                                2\tfoobar\t1970-01-01T00:00:00.000001Z
                                                """
                                );
                            }
                        }
                    });
        }
    }

    private void assertExportedParquet(
            CairoEngine engine,
            SqlExecutionContext sqlExecutionContext,
            DirectUtf8Sink parquetBytes,
            String fileName,
            String expected
    ) throws Exception {
        final int len = parquetBytes.size();
        Assert.assertTrue("expected non-empty Parquet payload", len > 12);
        try (Path outPath = new Path().of(root).concat(fileName)) {
            final long fd = Files.openRW(outPath.$(), CairoConfiguration.O_NONE);
            try {
                Files.truncate(fd, len);
                Assert.assertEquals(len, Files.write(fd, parquetBytes.ptr(), len, 0));
            } finally {
                Files.close(fd);
            }
        }
        assertQuery("SELECT * FROM read_parquet('" + fileName + "')")
                .withEngine(engine)
                .withContext(sqlExecutionContext)
                .noLeakCheck()
                .sizeMayVary()
                .returns(expected);
    }
}
