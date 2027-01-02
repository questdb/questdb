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

import io.questdb.Bootstrap;
import io.questdb.PropBootstrapConfiguration;
import io.questdb.PropertyKey;
import io.questdb.ServerMain;
import io.questdb.client.DefaultHttpClientConfiguration;
import io.questdb.client.cutlass.http.client.HttpClient;
import io.questdb.client.cutlass.http.client.HttpClientFactory;
import io.questdb.client.std.str.Utf8String;
import io.questdb.test.AbstractBootstrapTest;
import io.questdb.test.TestServerMain;
import io.questdb.test.tools.LogCapture;
import io.questdb.test.tools.TestUtils;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

import java.io.BufferedReader;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.io.OutputStream;
import java.net.HttpURLConnection;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

import static io.questdb.ParanoiaState.LOG_PARANOIA_MODE;
import static io.questdb.ParanoiaState.LOG_PARANOIA_MODE_NONE;
import static io.questdb.cutlass.http.HttpConstants.HEADER_IF_NONE_MATCH;
import static java.net.HttpURLConnection.*;

public class WebConsoleLoadingTest extends AbstractBootstrapTest {
    private static final String TEST_PAYLOAD = "<html><body><p>Dummy Web Console</p></body></html>";

    private long indexFileLastModified;

    @Before
    public void setUp() {
        super.setUp();
        TestUtils.unchecked(() -> {
            createDummyConfiguration();
            indexFileLastModified = createDummyWebConsole();
        });
        dbPath.parent().$();
    }

    @Test
    public void testEmptyRedirectFraming() throws Exception {
        testEmptyRedirectFraming("", Integer.MAX_VALUE);
        testEmptyRedirectFraming("/", Integer.MAX_VALUE);
        testEmptyRedirectFraming("/context", Integer.MAX_VALUE);
        testEmptyRedirectFraming("", 1);
        testEmptyRedirectFraming("/context", 1);
    }

    @Test
    public void testEmptyRedirectFramingWithoutKeepAlive() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final RecordingHttpClientNetwork network = new RecordingHttpClientNetwork();
            try (final TestServerMain serverMain = startWithEnvVariables(
                    PropertyKey.HTTP_SERVER_KEEP_ALIVE.getEnvVarName(), "false"
            ); HttpClient httpClient = network.newClient()) {
                final HttpClient.ResponseHeaders redirect = httpClient.newRequest("localhost", HTTP_PORT).GET().url("/").send();
                redirect.await();
                network.assertEmptyResponse(redirect, HTTP_MOVED_PERM);
                Assert.assertEquals("/index.html", redirect.getHeader(new Utf8String("Location")).toString());
                Assert.assertEquals("close", redirect.getHeader(new Utf8String("Connection")).toString());
            }
        });
    }

    @Test
    public void testHttpContextPathExecEndpoint() throws Exception {
        testHttpContextPathExecEndpoint("");
        testHttpContextPathExecEndpoint("/");
        testHttpContextPathExecEndpoint("/context");
    }

    @Test
    public void testInvalidUtf8UrlAndIfNoneMatchLogSafely() throws Exception {
        Assert.assertNotEquals(LOG_PARANOIA_MODE_NONE, LOG_PARANOIA_MODE);
        TestUtils.assertMemoryLeak(() -> {
            final LogCapture capture = new LogCapture();
            try {
                capture.start();
                try (final TestServerMain serverMain = startWithEnvVariables()) {
                    serverMain.start();

                    final ByteArrayOutputStream notFoundReq = new ByteArrayOutputStream();
                    notFoundReq.write("GET /bad".getBytes(StandardCharsets.US_ASCII));
                    notFoundReq.write(0x07);
                    notFoundReq.write("path.txt HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n".getBytes(StandardCharsets.US_ASCII));
                    Assert.assertEquals("HTTP/1.1 404 Not Found", sendRawHttpAndReadStatusLine(notFoundReq.toByteArray()));

                    final ByteArrayOutputStream malformedUtf8Req = new ByteArrayOutputStream();
                    malformedUtf8Req.write("GET /bad".getBytes(StandardCharsets.US_ASCII));
                    malformedUtf8Req.write(0x07);
                    malformedUtf8Req.write(0xE9);
                    malformedUtf8Req.write("path.txt HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n".getBytes(StandardCharsets.US_ASCII));
                    Assert.assertEquals("HTTP/1.1 400 Bad request", sendRawHttpAndReadStatusLine(malformedUtf8Req.toByteArray()));

                    final ByteArrayOutputStream abuseReq = new ByteArrayOutputStream();
                    abuseReq.write("GET /../bad".getBytes(StandardCharsets.US_ASCII));
                    abuseReq.write(0xC3);
                    abuseReq.write("abuse HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n".getBytes(StandardCharsets.US_ASCII));
                    Assert.assertEquals("HTTP/1.1 404 Not Found", sendRawHttpAndReadStatusLine(abuseReq.toByteArray()));

                    final ByteArrayOutputStream badEtagReq = new ByteArrayOutputStream();
                    badEtagReq.write("GET /index.html HTTP/1.1\r\nHost: localhost\r\nIf-None-Match: \"bad".getBytes(StandardCharsets.US_ASCII));
                    badEtagReq.write(0xE9);
                    badEtagReq.write("etag\"\r\nConnection: close\r\n\r\n".getBytes(StandardCharsets.US_ASCII));
                    Assert.assertEquals("HTTP/1.1 400 Bad request", sendRawHttpAndReadStatusLine(badEtagReq.toByteArray()));

                    capture.waitFor("incoming [url=/bad\\x07path.txt]");
                    capture.waitFor("not found [path=");
                    capture.assertLoggedRE("not found \\[path=[^\\n]*bad\\\\x07path\\.txt\\]");
                    capture.waitFor("incoming [url=/bad\\x07\\xE9path.txt]");
                    capture.waitFor("malformed UTF-8 URL: /bad\\x07\\xE9path.txt");
                    capture.waitFor("URL abuse: /../bad\\xC3abuse");
                    capture.waitFor("bad 'If-None-Match' [value=\"bad\\xE9etag\"]");
                }
            } finally {
                capture.stop();
            }
        });
    }

    @Test
    public void testMalformedUtf8AndNulByteUrlsRejected() throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (final TestServerMain serverMain = startWithEnvVariables()) {
                serverMain.start();

                final String malformedResp = sendRawHttpGet(concatBytes(
                        "/index.html".getBytes(StandardCharsets.US_ASCII),
                        new byte[]{(byte) 0xE9},
                        "garbage".getBytes(StandardCharsets.US_ASCII)
                ));
                Assert.assertTrue("expected 400 Bad Request, got: " + malformedResp, malformedResp.startsWith("HTTP/1.1 400 "));
                Assert.assertFalse("malformed URL must not serve truncated index.html", malformedResp.contains(TEST_PAYLOAD));

                final String nulResp = sendRawHttpGet(concatBytes(
                        "/index.html".getBytes(StandardCharsets.US_ASCII),
                        new byte[]{0x00},
                        "garbage".getBytes(StandardCharsets.US_ASCII)
                ));
                Assert.assertTrue("expected 404 Not Found for NUL byte URL, got: " + nulResp, nulResp.startsWith("HTTP/1.1 404 "));
                Assert.assertFalse("NUL byte URL must not serve truncated index.html", nulResp.contains(TEST_PAYLOAD));

                final String dotDotResp = sendRawHttpGet("/../index.html".getBytes(StandardCharsets.US_ASCII));
                Assert.assertTrue("expected 404 Not Found for .. URL, got: " + dotDotResp, dotDotResp.startsWith("HTTP/1.1 404 "));

                try (HttpClient httpClient = HttpClientFactory.newPlainTextInstance(new DefaultHttpClientConfiguration())) {
                    final HttpClient.Request badEtag = httpClient.newRequest("localhost", HTTP_PORT);
                    badEtag.GET().url("/index.html").header(HEADER_IF_NONE_MATCH.toString(), "\"not-a-number\"");
                    final HttpClient.ResponseHeaders rsp = badEtag.send();
                    ClientHttpUtils.awaitStatusCode(rsp, "400");
                }
            }
        });
    }

    @Test
    public void testNonAsciiWebConsoleContextPath() throws Exception {
        for (String contextPath : new String[]{"/caf\u00e9", "/\u65e5\u672c\u8a9e"}) {
            TestUtils.assertMemoryLeak(() -> {
                final String unicodeFilePayload = "<html><body>Unicode Asset</body></html>";
                final Path unicodeAsset = Path.of(root.toString(), "public", "\u65e5\u672c\u8a9e.html");
                Files.writeString(unicodeAsset, unicodeFilePayload, StandardCharsets.UTF_8);

                final Bootstrap bootstrap = new Bootstrap(
                        new PropBootstrapConfiguration() {
                            @Override
                            public Map<String, String> getEnv() {
                                final Map<String, String> env = new HashMap<>(super.getEnv());
                                env.put(PropertyKey.HTTP_CONTEXT_WEB_CONSOLE.getEnvVarName(), contextPath);
                                return Collections.unmodifiableMap(env);
                            }

                            @Override
                            public boolean useSite() {
                                return false;
                            }
                        },
                        getServerMainArgs()
                );

                try (final ServerMain serverMain = new ServerMain(bootstrap)) {
                    serverMain.start();

                    final String indexResp = sendRawHttpGet((contextPath + "/index.html").getBytes(StandardCharsets.UTF_8));
                    Assert.assertTrue("expected 200 OK for " + contextPath + "/index.html, got: " + indexResp, indexResp.startsWith("HTTP/1.1 200 "));
                    Assert.assertTrue("expected index payload, got: " + indexResp, indexResp.contains(TEST_PAYLOAD));

                    final String unicodeResp = sendRawHttpGet((contextPath + "/\u65e5\u672c\u8a9e.html").getBytes(StandardCharsets.UTF_8));
                    Assert.assertTrue("expected 200 OK for unicode asset under " + contextPath + ", got: " + unicodeResp, unicodeResp.startsWith("HTTP/1.1 200 "));
                    Assert.assertTrue("expected unicode payload, got: " + unicodeResp, unicodeResp.contains(unicodeFilePayload));

                    final String malformedResp = sendRawHttpGet(concatBytes(
                            (contextPath + "/index.html").getBytes(StandardCharsets.UTF_8),
                            new byte[]{(byte) 0xE9},
                            "garbage".getBytes(StandardCharsets.US_ASCII)
                    ));
                    Assert.assertTrue("expected 400 Bad Request for malformed suffix under " + contextPath + ", got: " + malformedResp, malformedResp.startsWith("HTTP/1.1 400 "));
                    Assert.assertFalse("malformed URL must not serve truncated index.html", malformedResp.contains(TEST_PAYLOAD));
                }
            });
        }
    }

    @Test
    public void testWebConsoleLoadsWhenPgDisabled() throws Exception {
        testWebConsoleLoads("", false);
        testWebConsoleLoads("/", false);
        testWebConsoleLoads("/context", false);
    }

    @Test
    public void testWebConsoleLoadsWhenPgEnabled() throws Exception {
        testWebConsoleLoads("", true);
        testWebConsoleLoads("/", true);
        testWebConsoleLoads("/context", true);
    }

    @Test
    public void testWebConsoleRootRedirects() throws Exception {
        testWebConsoleRootRedirects("");
        testWebConsoleRootRedirects("/");
        testWebConsoleRootRedirects("/context");
    }

    private static byte[] concatBytes(byte[]... parts) {
        int len = 0;
        for (byte[] p : parts) {
            len += p.length;
        }
        final byte[] out = new byte[len];
        int pos = 0;
        for (byte[] p : parts) {
            System.arraycopy(p, 0, out, pos, p.length);
            pos += p.length;
        }
        return out;
    }

    private static String sendRawHttpAndReadStatusLine(byte[] rawRequest) throws Exception {
        try (Socket sock = new Socket("localhost", HTTP_PORT)) {
            sock.setSoTimeout(5_000);
            final OutputStream out = sock.getOutputStream();
            out.write(rawRequest);
            out.flush();
            final BufferedReader reader = new BufferedReader(new InputStreamReader(sock.getInputStream(), StandardCharsets.ISO_8859_1));
            return reader.readLine();
        }
    }

    private static String sendRawHttpGet(byte[] rawUrlBytes) throws IOException {
        try (Socket socket = new Socket("127.0.0.1", HTTP_PORT)) {
            socket.setSoTimeout(10_000);
            final OutputStream out = socket.getOutputStream();
            out.write("GET ".getBytes(StandardCharsets.US_ASCII));
            out.write(rawUrlBytes);
            out.write(" HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n".getBytes(StandardCharsets.US_ASCII));
            out.flush();

            final ByteArrayOutputStream resp = new ByteArrayOutputStream();
            final InputStream in = socket.getInputStream();
            final byte[] buf = new byte[1024];
            int n;
            while ((n = in.read(buf)) != -1) {
                resp.write(buf, 0, n);
            }
            return resp.toString(StandardCharsets.ISO_8859_1);
        }
    }

    private void assertRequest(
            HttpClient httpClient,
            String contextPath,
            String resource,
            boolean cachedResponse,
            int expectedResponseCode,
            String expectedResponse
    ) {
        final HttpClient.Request request = httpClient.newRequest("localhost", HTTP_PORT);
        request.GET().url(contextPath + resource);
        if (cachedResponse) {
            request.header(HEADER_IF_NONE_MATCH.toString(), "\"" + indexFileLastModified + "\"");
        }
        ClientHttpUtils.assertResponse(request, expectedResponseCode, expectedResponse);
    }

    private void followRedirect(HttpClient httpClient, RecordingHttpClientNetwork network, String path, String expectedLocation) {
        network.clearReceived();
        final HttpClient.ResponseHeaders redirect = httpClient.newRequest("localhost", HTTP_PORT).GET().url(path).query("test", "1").send();
        redirect.await();
        network.assertEmptyResponse(redirect, HTTP_MOVED_PERM);
        Assert.assertEquals(expectedLocation, redirect.getHeader(new Utf8String("Location")).toString());

        // Closing ResponseHeaders disconnects the client, so consume and follow without closing it.
        network.clearReceived();
        final HttpClient.ResponseHeaders page = httpClient.newRequest("localhost", HTTP_PORT).GET().url(expectedLocation).send();
        ClientHttpUtils.awaitStatusCode(page, "200");
        Assert.assertEquals(TEST_PAYLOAD.length(), page.getContentLength());
        ClientHttpUtils.assertChunkedBody(page, TEST_PAYLOAD);
        network.assertStatusLine(HTTP_OK);
        network.assertSingleConnection();
    }

    private void testEmptyRedirectFraming(String contextPath, int sendFragmentSize) throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            final String normalizedContext = "/".equals(contextPath) ? "" : contextPath;
            final String pagePath = normalizedContext + "/index.html";
            final RecordingHttpClientNetwork network = new RecordingHttpClientNetwork();
            final Bootstrap bootstrap = new Bootstrap(
                    new PropBootstrapConfiguration() {
                        @Override
                        public Map<String, String> getEnv() {
                            final Map<String, String> env = new HashMap<>(super.getEnv());
                            env.put(PropertyKey.CAIRO_SQL_COLUMN_ALIAS_EXPRESSION_ENABLED.getEnvVarName(), "false");
                            env.put(PropertyKey.HTTP_CONTEXT_WEB_CONSOLE.getEnvVarName(), contextPath);
                            env.put(PropertyKey.DEBUG_HTTP_FORCE_SEND_FRAGMENTATION_CHUNK_SIZE.getEnvVarName(), Integer.toString(sendFragmentSize));
                            env.put(PropertyKey.HTTP_REDIRECT_COUNT.getEnvVarName(), "1");
                            env.put(PropertyKey.HTTP_REDIRECT_PREFIX.getEnvVarName() + "1", "/custom -> " + pagePath);
                            return Collections.unmodifiableMap(env);
                        }

                        @Override
                        public boolean useSite() {
                            return false;
                        }
                    },
                    getServerMainArgs()
            );
            try (final TestServerMain serverMain = new TestServerMain(bootstrap);
                 HttpClient httpClient = network.newClient()) {
                serverMain.start();
                followRedirect(httpClient, network, normalizedContext + "/", pagePath + "?test=1");

                network.clearReceived();
                final HttpClient.ResponseHeaders cached = httpClient.newRequest("localhost", HTTP_PORT).GET().url(pagePath)
                        .header(HEADER_IF_NONE_MATCH.toString(), "\"" + indexFileLastModified + "\"").send();
                cached.await();
                network.assertEmptyResponse(cached, HTTP_NOT_MODIFIED);

                network.clearReceived();
                final HttpClient.ResponseHeaders query = httpClient.newRequest("localhost", HTTP_PORT).GET()
                        .url(normalizedContext + "/exec").query("query", "SELECT 1").send();
                query.await();
                Assert.assertTrue(query.isChunked());
                ClientHttpUtils.assertChunkedBody(query,
                        "{\"query\":\"SELECT 1\",\"columns\":[{\"name\":\"1\",\"type\":\"INT\"}],\"timestamp\":-1,\"dataset\":[[1]],\"count\":1}");
                network.assertStatusLine(HTTP_OK);

                network.clearReceived();
                final HttpClient.ResponseHeaders ping = httpClient.newRequest("localhost", HTTP_PORT).GET().url("/ping").send();
                ping.await();
                network.assertEmptyResponse(ping, HTTP_NO_CONTENT);
                Assert.assertNotNull(ping.getHeader(new Utf8String("X-Influxdb-Version")));

                followRedirect(httpClient, network, "/custom", pagePath + "?test=1");
                followRedirect(httpClient, network, normalizedContext, pagePath + "?test=1");
            }
        });
    }

    private void testHttpContextPathExecEndpoint(String contextPathWebConsole) throws Exception {
        TestUtils.assertMemoryLeak(() -> {
            try (final TestServerMain serverMain = startWithEnvVariables(
                    PropertyKey.HTTP_CONTEXT_WEB_CONSOLE.getEnvVarName(), contextPathWebConsole
            )) {
                serverMain.start();

                try (HttpClient httpClient = HttpClientFactory.newPlainTextInstance(new DefaultHttpClientConfiguration())) {
                    final HttpClient.Request request = httpClient.newRequest("localhost", HTTP_PORT);
                    request.GET().url(contextPathWebConsole + "/exec").query("query", "select 1");
                    ClientHttpUtils.assertResponse(
                            request,
                            HttpURLConnection.HTTP_OK,
                            "{\"query\":\"select 1\",\"columns\":[{\"name\":\"1\",\"type\":\"INT\"}],\"timestamp\":-1,\"dataset\":[[1]],\"count\":1}"
                    );
                }
            }
        });
    }

    private void testWebConsoleLoads(String contextPath, boolean pgEnabled) throws Exception {
        final Bootstrap bootstrap = new Bootstrap(
                new PropBootstrapConfiguration() {
                    @Override
                    public Map<String, String> getEnv() {
                        final Map<String, String> env = new HashMap<>(super.getEnv());
                        env.put(PropertyKey.PG_ENABLED.getEnvVarName(), Boolean.toString(pgEnabled));
                        env.put(PropertyKey.HTTP_CONTEXT_WEB_CONSOLE.getEnvVarName(), contextPath);
                        return Collections.unmodifiableMap(env);
                    }

                    @Override
                    public boolean useSite() {
                        return false;
                    }
                },
                getServerMainArgs()
        );

        TestUtils.assertMemoryLeak(() -> {
            try (final ServerMain serverMain = new ServerMain(bootstrap)) {
                serverMain.start();

                try (HttpClient httpClient = HttpClientFactory.newPlainTextInstance(new DefaultHttpClientConfiguration())) {
                    assertRequest(httpClient, contextPath, "/index.html", true, HTTP_NOT_MODIFIED, "");
                    assertRequest(httpClient, contextPath, "/index.html", false, HTTP_OK, TEST_PAYLOAD);
                }
            }
        });
    }

    private void testWebConsoleRootRedirects(String contextPath) throws Exception {
        final Bootstrap bootstrap = new Bootstrap(
                new PropBootstrapConfiguration() {
                    @Override
                    public Map<String, String> getEnv() {
                        final Map<String, String> env = new HashMap<>(super.getEnv());
                        env.put(PropertyKey.HTTP_CONTEXT_WEB_CONSOLE.getEnvVarName(), contextPath);
                        return Collections.unmodifiableMap(env);
                    }

                    @Override
                    public boolean useSite() {
                        return false;
                    }
                },
                getServerMainArgs()
        );

        TestUtils.assertMemoryLeak(() -> {
            try (final ServerMain serverMain = new ServerMain(bootstrap)) {
                serverMain.start();

                try (HttpClient httpClient = HttpClientFactory.newPlainTextInstance(new DefaultHttpClientConfiguration())) {
                    assertRequest(httpClient, contextPath, "", true, HTTP_MOVED_PERM, "");
                    assertRequest(httpClient, contextPath, "", false, HTTP_MOVED_PERM, "");
                }
            }
        });
    }
}
