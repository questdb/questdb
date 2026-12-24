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
import io.questdb.cutlass.http.client.HttpClient;
import io.questdb.cutlass.http.client.HttpClientException;
import io.questdb.cutlass.http.client.HttpClientFactory;
import io.questdb.std.str.StringSink;
import io.questdb.test.AbstractBootstrapTest;
import io.questdb.test.TestServerMain;
import io.questdb.test.cutlass.qwp.QwpWireTestFixtures;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

import java.io.InputStream;
import java.io.OutputStream;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketTimeoutException;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

public class HttpRequestFramingTest extends AbstractBootstrapTest {
    private static final String SMUGGLED_CREATE_TABLE = "GET /exec?query=CREATE%20TABLE%20smuggled(x%20INT) HTTP/1.1\r\n" +
            "Host: localhost:" + HTTP_PORT + "\r\n" +
            "\r\n";

    @Before
    public void setUp() {
        super.setUp();
        TestUtils.unchecked(() -> createDummyConfiguration());
        dbPath.parent().$();
    }

    @Test
    public void testBareCrRejectedAndClosed() throws Exception {
        assertMemoryLeak(() -> {
            try (TestServerMain serverMain = startWithEnvVariables()) {
                String[] bareCrRequests = {
                        "POST /write HTTP/1.1\r\n" +
                                "Host: localhost:" + HTTP_PORT + "\r\n" +
                                "Content-\rLength: 5\r\n" +
                                "\r\n" +
                                "hello" +
                                SMUGGLED_CREATE_TABLE,
                        "POST /write HTTP/1.1\r\n" +
                                "Host: localhost:" + HTTP_PORT + "\r\n" +
                                "Content-Length: 1\r0\r\n" +
                                "\r\n" +
                                "0123456789" +
                                SMUGGLED_CREATE_TABLE,
                        "POST /write HTTP/1.1\r\n" +
                                "Host: localhost:" + HTTP_PORT + "\r\n" +
                                "Transfer-Encoding: chu\rnked\r\n" +
                                "\r\n" +
                                "0\r\n\r\n" +
                                SMUGGLED_CREATE_TABLE,
                        "POST /write HTTP/1.1\r\n" +
                                "Host: localhost:" + HTTP_PORT + "\r\n" +
                                "\r\r\n" +
                                SMUGGLED_CREATE_TABLE,
                        "GET /exec?query=SELECT%201\r HTTP/1.1\r\n" +
                                "Host: localhost:" + HTTP_PORT + "\r\n" +
                                "\r\n" +
                                SMUGGLED_CREATE_TABLE
                };
                for (String req : bareCrRequests) {
                    assertFramingRejectedAndClosed(req, 400, "Malformed HTTP header");
                }
                Assert.assertNull(serverMain.getEngine().getTableTokenIfExists("smuggled"));
            }
        });
    }

    @Test
    public void testColonlessAndObsFoldLinesRejectedAndClosed() throws Exception {
        assertMemoryLeak(() -> {
            try (TestServerMain serverMain = startWithEnvVariables()) {
                String[] requests = {
                        "POST /write HTTP/1.1\r\n" +
                                "Host: localhost:" + HTTP_PORT + "\r\n" +
                                " continuation\r\n" +
                                "Transfer-Encoding: chunked\r\n" +
                                "\r\n" +
                                "0\r\n\r\n" +
                                SMUGGLED_CREATE_TABLE,
                        "POST /write HTTP/1.1\r\n" +
                                "Host: localhost:" + HTTP_PORT + "\r\n" +
                                " continuation\r\n" +
                                "Content-Length: 5\r\n" +
                                "\r\n" +
                                "hello" +
                                SMUGGLED_CREATE_TABLE,
                        "POST /write HTTP/1.1\r\n" +
                                "Host: localhost:" + HTTP_PORT + "\r\n" +
                                " \r\n" +
                                "Content-Length: 5\r\n" +
                                "\r\n" +
                                "hello" +
                                SMUGGLED_CREATE_TABLE,
                        "POST /write HTTP/1.1\r\n" +
                                "Host: localhost:" + HTTP_PORT + "\r\n" +
                                "Transfer-Encoding chunked\r\n" +
                                "\r\n" +
                                "0\r\n\r\n" +
                                SMUGGLED_CREATE_TABLE
                };
                for (String req : requests) {
                    assertFramingRejectedAndClosed(req, 400, "Malformed HTTP header");
                }
                Assert.assertNull(serverMain.getEngine().getTableTokenIfExists("smuggled"));
            }
        });
    }

    @Test
    public void testDuplicateContentLengthRejectedAndClosed() throws Exception {
        assertMemoryLeak(() -> {
            try (TestServerMain serverMain = startWithEnvVariables()) {
                String[] requests = {
                        "POST /write HTTP/1.1\r\n" +
                                "Host: localhost:" + HTTP_PORT + "\r\n" +
                                "Connection: keep-alive\r\n" +
                                "Content-Length: 5\r\n" +
                                "Content-Length: 5\r\n" +
                                "\r\n" +
                                "hello" +
                                SMUGGLED_CREATE_TABLE,
                        "POST /write HTTP/1.1\r\n" +
                                "Host: localhost:" + HTTP_PORT + "\r\n" +
                                "Content-Length: 5\r\n" +
                                "content-length: 10\r\n" +
                                "\r\n" +
                                "0123456789" +
                                SMUGGLED_CREATE_TABLE,
                        "GET /exec?query=SELECT%201 HTTP/1.1\r\n" +
                                "Host: localhost:" + HTTP_PORT + "\r\n" +
                                "Content-Length: 0\r\n" +
                                "Content-Length: 0\r\n" +
                                "\r\n" +
                                SMUGGLED_CREATE_TABLE
                };
                for (String req : requests) {
                    assertFramingRejectedAndClosed(req, 400, "Duplicate Content-Length header");
                }
                Assert.assertNull(serverMain.getEngine().getTableTokenIfExists("smuggled"));
            }
        });
    }

    @Test
    public void testDuplicateTransferEncodingRejectedAndClosed() throws Exception {
        assertMemoryLeak(() -> {
            try (TestServerMain serverMain = startWithEnvVariables()) {
                String[] requests = {
                        "POST /write HTTP/1.1\r\n" +
                                "Host: localhost:" + HTTP_PORT + "\r\n" +
                                "Transfer-Encoding: chunked\r\n" +
                                "Transfer-Encoding: chunked\r\n" +
                                "\r\n" +
                                "0\r\n\r\n" +
                                SMUGGLED_CREATE_TABLE,
                        "POST /write HTTP/1.1\r\n" +
                                "Host: localhost:" + HTTP_PORT + "\r\n" +
                                "Transfer-Encoding: gzip\r\n" +
                                "transfer-encoding: chunked\r\n" +
                                "\r\n" +
                                "0\r\n\r\n" +
                                SMUGGLED_CREATE_TABLE
                };
                for (String req : requests) {
                    assertFramingRejectedAndClosed(req, 400, "Duplicate Transfer-Encoding header");
                }
                Assert.assertNull(serverMain.getEngine().getTableTokenIfExists("smuggled"));
            }
        });
    }

    @Test
    public void testFramingErrorsEnforcedWithAuthEnabled() throws Exception {
        assertMemoryLeak(() -> {
            try (TestServerMain serverMain = startWithEnvVariables(
                    PropertyKey.HTTP_USER.getEnvVarName(), "admin",
                    PropertyKey.HTTP_PASSWORD.getEnvVarName(), "quest"
            )) {
                // Return 400/501 with Connection: close even when auth is enabled without credentials,
                // rather than masking framing errors as 401 on a keep-alive socket.
                assertFramingRejectedAndClosed(
                        "POST /write HTTP/1.1\r\n" +
                                "Host: localhost:" + HTTP_PORT + "\r\n" +
                                "Content-Length: 5\r\n" +
                                "Transfer-Encoding: chunked\r\n" +
                                "\r\n" +
                                "0\r\n\r\n" +
                                SMUGGLED_CREATE_TABLE,
                        400,
                        "both Transfer-Encoding and Content-Length"
                );

                assertFramingRejectedAndClosed(
                        "POST /write HTTP/1.1\r\n" +
                                "Host: localhost:" + HTTP_PORT + "\r\n" +
                                "Transfer-Encoding: gzip\r\n" +
                                "\r\n" +
                                "body" +
                                SMUGGLED_CREATE_TABLE,
                        501,
                        "Unsupported Transfer-Encoding"
                );

                Assert.assertNull(serverMain.getEngine().getTableTokenIfExists("smuggled"));
            }
        });
    }

    @Test
    public void testFramingErrorsUnderSendAndRecvFragmentation() throws Exception {
        assertMemoryLeak(() -> {
            try (TestServerMain serverMain = startWithEnvVariables(
                    PropertyKey.DEBUG_HTTP_FORCE_SEND_FRAGMENTATION_CHUNK_SIZE.getEnvVarName(), "16",
                    PropertyKey.DEBUG_HTTP_FORCE_RECV_FRAGMENTATION_CHUNK_SIZE.getEnvVarName(), "5"
            )) {
                assertFramingRejectedAndClosed(
                        "POST /write HTTP/1.1\r\n" +
                                "Host: localhost:" + HTTP_PORT + "\r\n" +
                                "Connection: keep-alive\r\n" +
                                "Content-Length: 5\r\n" +
                                "Transfer-Encoding: chunked\r\n" +
                                "\r\n" +
                                "0\r\n\r\n" +
                                SMUGGLED_CREATE_TABLE,
                        400,
                        "both Transfer-Encoding and Content-Length"
                );

                assertFramingRejectedAndClosed(
                        "POST /write HTTP/1.1\r\n" +
                                "Host: localhost:" + HTTP_PORT + "\r\n" +
                                "Connection: keep-alive\r\n" +
                                "Transfer-Encoding: gzip, chunked\r\n" +
                                "\r\n" +
                                "0\r\n\r\n" +
                                SMUGGLED_CREATE_TABLE,
                        501,
                        "Unsupported Transfer-Encoding"
                );

                final String line = "frag_tbl v=1i\n";
                try (Socket socket = new Socket("127.0.0.1", HTTP_PORT)) {
                    socket.setSoTimeout(10_000);
                    final OutputStream out = socket.getOutputStream();
                    final InputStream in = socket.getInputStream();

                    final String r1 = "POST /write HTTP/1.1\r\n" +
                            "Host:localhost:" + HTTP_PORT + "\r\n" +
                            "X-Empty:\r\n" +
                            "Content-Length:" + line.length() + "\r\n" +
                            "\r\n" +
                            line;
                    String resp1 = QwpWireTestFixtures.exchange(out, in, r1);
                    Assert.assertTrue(resp1, resp1.startsWith("HTTP/1.1 204 "));

                    final String r2 = "POST /write HTTP/1.1\r\n" +
                            "Host: localhost:" + HTTP_PORT + "\r\n" +
                            "Transfer-Encoding:chunked\r\n" +
                            "\r\n" +
                            Integer.toHexString(line.length()) + "\r\n" +
                            line + "\r\n" +
                            "0\r\n\r\n";
                    String resp2 = QwpWireTestFixtures.exchange(out, in, r2);
                    Assert.assertTrue(resp2, resp2.startsWith("HTTP/1.1 204 "));
                }

                Assert.assertNull(serverMain.getEngine().getTableTokenIfExists("smuggled"));
                TestUtils.assertEventually(() -> serverMain.assertSql("SELECT count() FROM frag_tbl", "count\n2\n"));
            }
        });
    }

    @Test
    public void testHttpClientResponseFramingValidationAndOws() throws Exception {
        assertMemoryLeak(() -> {
            assertClientReceivesBody(
                    "HTTP/1.1 200 OK\r\n" +
                            "Content-Length:5\r\n" +
                            "X-Empty:\r\n" +
                            "\r\n" +
                            "hello",
                    "hello"
            );
            assertClientReceivesBody(
                    "HTTP/1.1 200 OK\r\n" +
                            "Transfer-Encoding:chunked\r\n" +
                            "\r\n" +
                            "5\r\nhello\r\n0\r\n\r\n",
                    "hello"
            );

            String[] badResponses = {
                    "HTTP/1.1 200 OK\r\nContent-Length: 5\r\nContent-Length: 5\r\n\r\nhello",
                    "HTTP/1.1 200 OK\r\nContent-Length: -1\r\n\r\n",
                    "HTTP/1.1 200 OK\r\nContent-Length: 1_0\r\n\r\n",
                    "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nContent-Length: 5\r\n\r\n0\r\n\r\n",
                    "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nTransfer-Encoding: chunked\r\n\r\n0\r\n\r\n",
                    "HTTP/1.1 200 OK\r\nTransfer-Encoding: gzip\r\n\r\n",
                    "HTTP/1.1 200 OK\r\nTransfer-Encoding: \r\n\r\n",
                    "HTTP/1.1 200 OK\r\nContent-Length : 5\r\n\r\nhello",
                    "HTTP/1.1 200 OK\r\n continuation-no-colon\r\nContent-Length: 5\r\n\r\nhello",
                    "HTTP/1.1 200 OK\r\nContent-Length 5\r\n\r\nhello",
                    "HTTP/1.1 200 OK\r\nContent-Length: 1\r0\r\n\r\n0123456789",
                    "HTTP/1.1 200 OK\r\nContent-\rLength: 5\r\n\r\nhello",
                    "HTTP/1.1 200 OK\r\n\r\r\n"
            };
            for (String rawResponse : badResponses) {
                assertClientRejectsResponse(rawResponse);
            }
        });
    }

    @Test
    public void testInvalidHeaderNamesRejectedAndClosed() throws Exception {
        assertMemoryLeak(() -> {
            try (TestServerMain serverMain = startWithEnvVariables()) {
                String[] badHeaders = {
                        "Content-Length : 5\r\n",
                        "Content-Length\t: 5\r\n",
                        "Transfer-Encoding : chunked\r\n",
                        " X-Obs-Fold: val\r\n",
                        ": empty\r\n"
                };
                for (String badHeader : badHeaders) {
                    assertFramingRejectedAndClosed(
                            "POST /write HTTP/1.1\r\n" +
                                    "Host: localhost:" + HTTP_PORT + "\r\n" +
                                    badHeader +
                                    "\r\n" +
                                    "hello" +
                                    SMUGGLED_CREATE_TABLE,
                            400,
                            "Malformed HTTP header"
                    );
                }
                Assert.assertNull(serverMain.getEngine().getTableTokenIfExists("smuggled"));
            }
        });
    }

    @Test
    public void testKeepAliveClosedOnSubsequentSmugglingAttempt() throws Exception {
        assertMemoryLeak(() -> {
            try (
                    TestServerMain serverMain = startWithEnvVariables();
                    Socket socket = new Socket("127.0.0.1", HTTP_PORT)
            ) {
                socket.setSoTimeout(10_000);
                final OutputStream out = socket.getOutputStream();
                final InputStream in = socket.getInputStream();

                String ok = QwpWireTestFixtures.exchange(
                        out,
                        in,
                        "GET /exec?query=SELECT%201 HTTP/1.1\r\nHost: localhost:" + HTTP_PORT + "\r\n\r\n"
                );
                Assert.assertTrue(ok, ok.startsWith("HTTP/1.1 200 OK\r\n"));
                Assert.assertFalse(ok, ok.contains("Connection: close\r\n"));

                String smugglingRequest = "POST /write HTTP/1.1\r\n" +
                        "Host: localhost:" + HTTP_PORT + "\r\n" +
                        "Connection: keep-alive\r\n" +
                        "Content-Length: 5\r\n" +
                        "Transfer-Encoding: chunked\r\n" +
                        "\r\n" +
                        "0\r\n\r\n" +
                        SMUGGLED_CREATE_TABLE;
                out.write(smugglingRequest.getBytes(StandardCharsets.US_ASCII));
                out.flush();

                String headers = QwpWireTestFixtures.readHttpHeaders(in);
                String body = QwpWireTestFixtures.readChunkedBody(in, headers);
                Assert.assertTrue(headers, headers.startsWith("HTTP/1.1 400 "));
                Assert.assertTrue(headers, headers.contains("Connection: close\r\n"));
                TestUtils.assertContains(body, "both Transfer-Encoding and Content-Length");
                assertClosedByServer(in);

                Assert.assertNull(serverMain.getEngine().getTableTokenIfExists("smuggled"));
            }
        });
    }

    @Test
    public void testMalformedContentLengthRejectedAndClosed() throws Exception {
        assertMemoryLeak(() -> {
            try (TestServerMain serverMain = startWithEnvVariables()) {
                String[] badValues = {
                        "",
                        "   ",
                        "-1",
                        "+5",
                        "1_000",
                        "abc",
                        "5, 5",
                        "5 5",
                        "9223372036854775808"
                };
                for (String value : badValues) {
                    assertFramingRejectedAndClosed(
                            "POST /write HTTP/1.1\r\n" +
                                    "Host: localhost:" + HTTP_PORT + "\r\n" +
                                    "Content-Length: " + value + "\r\n" +
                                    "\r\n" +
                                    "hello" +
                                    SMUGGLED_CREATE_TABLE,
                            400,
                            "Malformed Content-Length header"
                    );
                }

                assertFramingRejectedAndClosed(
                        "GET /exec?query=SELECT%201 HTTP/1.1\r\n" +
                                "Host: localhost:" + HTTP_PORT + "\r\n" +
                                "Content-Length: -1\r\n" +
                                "\r\n" +
                                SMUGGLED_CREATE_TABLE,
                        400,
                        "Malformed Content-Length header"
                );

                Assert.assertNull(serverMain.getEngine().getTableTokenIfExists("smuggled"));
            }
        });
    }

    @Test
    public void testTransferEncodingAndContentLengthConflictRejectedAndClosed() throws Exception {
        assertMemoryLeak(() -> {
            try (TestServerMain serverMain = startWithEnvVariables()) {
                String[] requests = {
                        "POST /write HTTP/1.1\r\n" +
                                "Host: localhost:" + HTTP_PORT + "\r\n" +
                                "Content-Length: 5\r\n" +
                                "Transfer-Encoding: chunked\r\n" +
                                "\r\n" +
                                "0\r\n\r\n" +
                                SMUGGLED_CREATE_TABLE,
                        "POST /write HTTP/1.1\r\n" +
                                "Host: localhost:" + HTTP_PORT + "\r\n" +
                                "Content-Length: 0\r\n" +
                                "Transfer-Encoding: chunked\r\n" +
                                "\r\n" +
                                "0\r\n\r\n" +
                                SMUGGLED_CREATE_TABLE,
                        "GET /exec?query=SELECT%201 HTTP/1.1\r\n" +
                                "Host: localhost:" + HTTP_PORT + "\r\n" +
                                "Content-Length: 0\r\n" +
                                "Transfer-Encoding: chunked\r\n" +
                                "\r\n" +
                                SMUGGLED_CREATE_TABLE,
                        "PUT /write HTTP/1.1\r\n" +
                                "Host: localhost:" + HTTP_PORT + "\r\n" +
                                "Content-Length: 0\r\n" +
                                "Transfer-Encoding: chunked\r\n" +
                                "\r\n" +
                                SMUGGLED_CREATE_TABLE,
                        "DELETE /write HTTP/1.1\r\n" +
                                "Host: localhost:" + HTTP_PORT + "\r\n" +
                                "Content-Length: 0\r\n" +
                                "Transfer-Encoding: chunked\r\n" +
                                "\r\n" +
                                SMUGGLED_CREATE_TABLE,
                        // Multipart POST must reject before consumeMultipart.
                        "POST /imp HTTP/1.1\r\n" +
                                "Host: localhost:" + HTTP_PORT + "\r\n" +
                                "Content-Type: multipart/form-data; boundary=abc\r\n" +
                                "Content-Length: 10\r\n" +
                                "Transfer-Encoding: chunked\r\n" +
                                "\r\n" +
                                "not-multipart" +
                                SMUGGLED_CREATE_TABLE,
                        // Unsupported TE + CL conflict returns 400 (smuggling rejection takes precedence).
                        "POST /write HTTP/1.1\r\n" +
                                "Host: localhost:" + HTTP_PORT + "\r\n" +
                                "Content-Length: 5\r\n" +
                                "Transfer-Encoding: gzip\r\n" +
                                "\r\n" +
                                "hello" +
                                SMUGGLED_CREATE_TABLE
                };
                for (String req : requests) {
                    assertFramingRejectedAndClosed(req, 400, "both Transfer-Encoding and Content-Length");
                }
                Assert.assertNull(serverMain.getEngine().getTableTokenIfExists("smuggled"));
            }
        });
    }

    @Test
    public void testTransferEncodingMalformedAndUnsupported() throws Exception {
        assertMemoryLeak(() -> {
            try (TestServerMain serverMain = startWithEnvVariables()) {
                String[] unsupportedValues = {
                        "gzip",
                        "deflate",
                        "compress",
                        "identity",
                        "gzip, chunked",
                        "br, chunked",
                        "x-custom"
                };
                for (String value : unsupportedValues) {
                    assertFramingRejectedAndClosed(
                            "POST /write HTTP/1.1\r\n" +
                                    "Host: localhost:" + HTTP_PORT + "\r\n" +
                                    "Transfer-Encoding: " + value + "\r\n" +
                                    "\r\n" +
                                    "body-bytes" +
                                    SMUGGLED_CREATE_TABLE,
                            501,
                            "Unsupported Transfer-Encoding"
                    );
                }

                assertFramingRejectedAndClosed(
                        "GET /exec?query=SELECT%201 HTTP/1.1\r\n" +
                                "Host: localhost:" + HTTP_PORT + "\r\n" +
                                "Transfer-Encoding: gzip\r\n" +
                                "\r\n" +
                                SMUGGLED_CREATE_TABLE,
                        501,
                        "Unsupported Transfer-Encoding"
                );

                String[] malformedValues = {
                        "",
                        "   \t ",
                        ",",
                        ", ,",
                        "chunked, chunked",
                        "chunked, gzip",
                        "gzip, chunked, deflate",
                        "chunked;foo=bar",
                        "chunked gzip",
                        "gzip, bad token"
                };
                for (String value : malformedValues) {
                    assertFramingRejectedAndClosed(
                            "POST /write HTTP/1.1\r\n" +
                                    "Host: localhost:" + HTTP_PORT + "\r\n" +
                                    "Transfer-Encoding: " + value + "\r\n" +
                                    "\r\n" +
                                    "body-bytes" +
                                    SMUGGLED_CREATE_TABLE,
                            400,
                            "Malformed Transfer-Encoding header"
                    );
                }

                Assert.assertNull(serverMain.getEngine().getTableTokenIfExists("smuggled"));
            }
        });
    }

    @Test
    public void testValidRfc9112EdgeCases() throws Exception {
        assertMemoryLeak(() -> {
            try (
                    TestServerMain serverMain = startWithEnvVariables();
                    Socket socket = new Socket("127.0.0.1", HTTP_PORT)
            ) {
                socket.setSoTimeout(10_000);
                final OutputStream out = socket.getOutputStream();
                final InputStream in = socket.getInputStream();

                final String line1 = "rfc9112_tbl v=1i\n";
                String resp1 = QwpWireTestFixtures.exchange(
                        out,
                        in,
                        "POST /write HTTP/1.1\r\n" +
                                "Host:localhost:" + HTTP_PORT + "\r\n" +
                                "Content-Length:" + line1.length() + "\r\n" +
                                "\r\n" +
                                line1
                );
                Assert.assertTrue(resp1, resp1.startsWith("HTTP/1.1 204 "));

                final String line2 = "rfc9112_tbl v=2i\n";
                String resp2 = QwpWireTestFixtures.exchange(
                        out,
                        in,
                        "POST /write HTTP/1.1\r\n" +
                                "Host: \t localhost:" + HTTP_PORT + " \t\r\n" +
                                "Content-Length: \t " + line2.length() + " \t \r\n" +
                                "\r\n" +
                                line2
                );
                Assert.assertTrue(resp2, resp2.startsWith("HTTP/1.1 204 "));

                final String line3 = "rfc9112_tbl v=3i\n";
                String resp3 = QwpWireTestFixtures.exchange(
                        out,
                        in,
                        "POST /write HTTP/1.1\r\n" +
                                "Host: localhost:" + HTTP_PORT + "\r\n" +
                                "Transfer-Encoding:chunked\r\n" +
                                "\r\n" +
                                Integer.toHexString(line3.length()) + "\r\n" +
                                line3 + "\r\n" +
                                "0\r\n\r\n"
                );
                Assert.assertTrue(resp3, resp3.startsWith("HTTP/1.1 204 "));

                final String line4 = "rfc9112_tbl v=4i\n";
                String resp4 = QwpWireTestFixtures.exchange(
                        out,
                        in,
                        "POST /write HTTP/1.1\r\n" +
                                "Host: localhost:" + HTTP_PORT + "\r\n" +
                                "Transfer-Encoding:  \t CHUNKED \t \r\n" +
                                "\r\n" +
                                Integer.toHexString(line4.length()) + "\r\n" +
                                line4 + "\r\n" +
                                "0\r\n\r\n"
                );
                Assert.assertTrue(resp4, resp4.startsWith("HTTP/1.1 204 "));

                String resp5 = QwpWireTestFixtures.exchange(
                        out,
                        in,
                        "GET /exec?query=SELECT%201 HTTP/1.1\r\n" +
                                "Host: localhost:" + HTTP_PORT + "\r\n" +
                                "X-Empty:\r\n" +
                                "X-Spaces:   \t \r\n" +
                                "Content-Length: 0\r\n" +
                                "\r\n"
                );
                Assert.assertTrue(resp5, resp5.startsWith("HTTP/1.1 200 OK\r\n"));

                String resp6 = QwpWireTestFixtures.exchange(
                        out,
                        in,
                        "POST /write HTTP/1.1\r\n" +
                                "Host: localhost:" + HTTP_PORT + "\r\n" +
                                "Content-Length: 0\r\n" +
                                "\r\n"
                );
                Assert.assertTrue(resp6, resp6.startsWith("HTTP/1.1 204 "));

                TestUtils.assertEventually(() -> serverMain.assertSql(
                        "SELECT v FROM rfc9112_tbl ORDER BY v",
                        "v\n1\n2\n3\n4\n"
                ));
            }
        });
    }

    private static void assertClientReceivesBody(String rawResponse, String expectedBody) throws Exception {
        runAgainstRawResponse(rawResponse, resp -> {
            resp.await();
            TestUtils.assertEquals("200", resp.getStatusCode());
            StringSink sink = new StringSink();
            resp.getResponse().copyTextTo(sink);
            TestUtils.assertEquals(expectedBody, sink);
        });
    }

    private static void assertClientRejectsResponse(String rawResponse) throws Exception {
        runAgainstRawResponse(rawResponse, resp -> {
            try {
                resp.await();
                Assert.fail("expected HttpClientException for response: " + rawResponse);
            } catch (HttpClientException expected) {
                // expected
            }
        });
    }

    private static void assertClosedByServer(InputStream in) throws Exception {
        try {
            Assert.assertEquals("server must close connection after framing error", -1, in.read());
        } catch (SocketTimeoutException e) {
            Assert.fail("server kept connection open after framing error");
        }
    }

    private static void assertFramingRejectedAndClosed(
            String rawRequest,
            int expectedStatusCode,
            String expectedBodySubstring
    ) throws Exception {
        try (Socket socket = new Socket("127.0.0.1", HTTP_PORT)) {
            socket.setSoTimeout(10_000);
            final OutputStream out = socket.getOutputStream();
            final InputStream in = socket.getInputStream();
            out.write(rawRequest.getBytes(StandardCharsets.US_ASCII));
            out.flush();

            final String headers = QwpWireTestFixtures.readHttpHeaders(in);
            final String body = QwpWireTestFixtures.readChunkedBody(in, headers);
            Assert.assertTrue(
                    "expected status " + expectedStatusCode + " in headers:\n" + headers + "\nfor request:\n" + rawRequest,
                    headers.startsWith("HTTP/1.1 " + expectedStatusCode + " ")
            );
            Assert.assertTrue(
                    "expected Connection: close in headers:\n" + headers,
                    headers.contains("Connection: close\r\n")
            );
            TestUtils.assertContains(body, expectedBodySubstring);
            assertClosedByServer(in);
        }
    }

    private static void runAgainstRawResponse(
            String rawResponse,
            Consumer<HttpClient.ResponseHeaders> assertions
    ) throws Exception {
        try (ServerSocket server = new ServerSocket(0)) {
            final int port = server.getLocalPort();
            final AtomicReference<Throwable> serverError = new AtomicReference<>();
            final Thread serverThread = new Thread(() -> {
                try (Socket client = server.accept()) {
                    client.setSoTimeout(5_000);
                    final InputStream in = client.getInputStream();
                    QwpWireTestFixtures.readHttpHeaders(in);
                    final OutputStream out = client.getOutputStream();
                    out.write(rawResponse.getBytes(StandardCharsets.US_ASCII));
                    out.flush();
                } catch (Throwable t) {
                    serverError.set(t);
                }
            });
            serverThread.start();
            try (HttpClient client = HttpClientFactory.newPlainTextInstance(new DefaultHttpClientConfiguration())) {
                HttpClient.Request req = client.newRequest("127.0.0.1", port);
                try (HttpClient.ResponseHeaders resp = req.GET().url("/").send()) {
                    assertions.accept(resp);
                }
            } finally {
                serverThread.join(5_000);
            }
            if (serverError.get() != null) {
                throw new AssertionError("server thread failed", serverError.get());
            }
        }
    }
}
