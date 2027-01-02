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

import io.questdb.*;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.DefaultCairoConfiguration;
import io.questdb.cairo.wal.QdbrWalLocker;
import io.questdb.client.DefaultHttpClientConfiguration;
import io.questdb.client.cutlass.http.client.HttpClient;
import io.questdb.client.cutlass.http.client.HttpClientFactory;
import io.questdb.client.cutlass.line.http.AbstractLineHttpSender;
import io.questdb.metrics.LongGauge;
import io.questdb.preferences.PreferencesMap;
import io.questdb.preferences.PreferencesUpdateListener;
import io.questdb.preferences.SettingsStore;
import io.questdb.std.FilesFacade;
import io.questdb.std.FilesFacadeImpl;
import io.questdb.std.MemoryTag;
import io.questdb.std.Rnd;
import io.questdb.std.Unsafe;
import io.questdb.std.str.CharSink;
import io.questdb.std.str.DirectUtf8Sink;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8StringSink;
import io.questdb.std.str.Utf8s;
import io.questdb.test.AbstractBootstrapTest;
import io.questdb.test.TestServerMain;
import io.questdb.test.cairo.DefaultTestCairoConfiguration;
import io.questdb.test.cutlass.qwp.QwpWireTestFixtures;
import io.questdb.test.std.TestFilesFacadeImpl;
import io.questdb.test.tools.LogCapture;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.NotNull;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

import java.io.File;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static io.questdb.PropServerConfiguration.JsonPropertyValueFormatter.*;
import static io.questdb.PropertyKey.DEBUG_FORCE_RECV_FRAGMENTATION_CHUNK_SIZE;
import static io.questdb.PropertyKey.DEBUG_FORCE_SEND_FRAGMENTATION_CHUNK_SIZE;
import static io.questdb.client.Sender.PROTOCOL_VERSION_V3;
import static io.questdb.preferences.SettingsStore.Mode.MERGE;
import static io.questdb.preferences.SettingsStore.Mode.OVERWRITE;
import static io.questdb.test.tools.TestUtils.assertEquals;
import static io.questdb.test.tools.TestUtils.unchecked;
import static java.net.HttpURLConnection.*;

public class SettingsEndpointTest extends AbstractBootstrapTest {
    private static final String DEFAULT_PAYLOAD = "{" +
            "\"config\":{" +
            "}," +
            "\"preferences.version\":0," +
            "\"preferences\":{" +
            "}" +
            "}";

    private static final String OSS_PAYLOAD = "{" +
            "\"config\":{" +
            "\"release.type\":\"OSS\"," +
            "\"release.version\":\"[DEVELOPMENT]\"," +
            "\"http.settings.readonly\":false," +
            "\"accepting.writes\":[\"http\", \"tcp\", \"pgwire\"]," +
            "\"line.proto.support.versions\":[1,2,3]," +
            "\"ilp.proto.transports\":[\"tcp\", \"http\"]," +
            "\"posthog.enabled\":false," +
            "\"posthog.api.key\":null," +
            "\"cairo.max.file.name.length\":127" +
            "}," +
            "\"preferences.version\":0," +
            "\"preferences\":{" +
            "}" +
            "}";

    private static final String PREFERENCES_DROPPED = "could not load all preferences, they exceed the limits, the next save deletes the rest";

    private static final String TEST_PAYLOAD = "{" +
            "\"config\":{" +
            "\"cairo.snapshot.instance.id\":\"db\"," +
            "\"cairo.max.file.name.length\":127," +
            "\"cairo.wal.supported\":true," +
            "\"posthog.enabled\":false," +
            "\"posthog.api.key\":null" +
            "}," +
            "\"preferences.version\":0," +
            "\"preferences\":{" +
            "}" +
            "}";

    private final Utf8StringSink sink = new Utf8StringSink();

    public static void assertSettingsRequest(HttpClient httpClient, String expectedHttpResponse) {
        final HttpClient.Request request = httpClient.newRequest("localhost", HTTP_PORT);
        request.GET().url("/settings");
        ClientHttpUtils.assertResponse(request, HTTP_OK, expectedHttpResponse);
    }

    // sends the preferences in two chunks, split in the middle of the document
    private static void assertChunkedPreferencesRequest(HttpClient httpClient, String preferences, SettingsStore.Mode mode, long version, int expectedStatusCode, String expectedHttpResponse) {
        final HttpClient.Request request = httpClient.newRequest("localhost", HTTP_PORT);
        if (mode == OVERWRITE) {
            request.PUT();
        } else {
            request.POST();
        }
        request.url("/settings?version=" + version).withChunkedContent();
        final int split = preferences.length() / 2;
        for (String chunk : new String[]{preferences.substring(0, split), preferences.substring(split)}) {
            request.putAscii(Integer.toHexString(chunk.length())).putEOL();
            request.putAscii(chunk).putEOL();
        }
        request.putAscii('0').putEOL().putEOL();
        ClientHttpUtils.assertResponse(request, expectedStatusCode, expectedHttpResponse);
    }

    private static void assertPreferencesRequest(HttpClient httpClient, String preferences, SettingsStore.Mode mode, long version, int expectedStatusCode, String expectedHttpResponse) {
        assertPreferencesRequest(httpClient, preferences, mode, version, null, null, expectedStatusCode, expectedHttpResponse);
    }

    private static void assertPreferencesRequest(HttpClient httpClient, String preferences, SettingsStore.Mode mode, long version, String username, String password, int expectedStatusCode, String expectedHttpResponse) {
        ClientHttpUtils.assertResponse(newPreferencesRequest(httpClient, preferences, mode, version, username, password), expectedStatusCode, expectedHttpResponse);
    }

    // asserts that the update fails with 400, and that the response contains the expected text
    private static void assertPreferencesRequestFails(HttpClient httpClient, String preferences, SettingsStore.Mode mode, long version, String expectedError) {
        try (HttpClient.ResponseHeaders headers = newPreferencesRequest(httpClient, preferences, mode, version, null, null).send()) {
            ClientHttpUtils.awaitStatusCode(headers, "400");
            ClientHttpUtils.assertChunkedBodyContains(headers, expectedError);
        }
    }

    private static HttpClient.Request newPreferencesRequest(HttpClient httpClient, String preferences, SettingsStore.Mode mode, long version, String username, String password) {
        final HttpClient.Request request = httpClient.newRequest("localhost", HTTP_PORT);

        switch (mode) {
            case OVERWRITE:
                request.PUT();
                break;
            case MERGE:
                request.POST();
                break;
            default:
                Assert.fail("Unexpected preferences update mode");
        }

        request.url("/settings?version=" + version);
        if (username != null) {
            request.authBasic(username, password);
        }
        return request.withContent().put(preferences);
    }

    // the GET /settings response of an OSS server with default settings
    private static String ossSettings(long preferencesVersion, String preferences) {
        return "{" +
                "\"config\":{" +
                "\"release.type\":\"OSS\"," +
                "\"release.version\":\"[DEVELOPMENT]\"," +
                "\"http.settings.readonly\":false," +
                "\"accepting.writes\":[\"http\", \"tcp\", \"pgwire\"]," +
                "\"line.proto.support.versions\":[1,2,3]," +
                "\"ilp.proto.transports\":[\"tcp\", \"http\"]," +
                "\"posthog.enabled\":false," +
                "\"posthog.api.key\":null," +
                "\"cairo.max.file.name.length\":127" +
                "}," +
                "\"preferences.version\":" + preferencesVersion + "," +
                "\"preferences\":" + preferences +
                "}";
    }

    // a single preference, which makes the preferences exactly size bytes
    private static String preferencesOfSize(int size) {
        final String preferences = "{\"key\":\"" + "x".repeat(size - "{\"key\":\"\"}".length()) + "\"}";
        Assert.assertEquals(size, preferences.length());
        return preferences;
    }

    private static String preferencesWithEntries(int entryCount) {
        final StringBuilder preferences = new StringBuilder("{");
        for (int i = 0; i < entryCount; i++) {
            preferences.append(i > 0 ? "," : "").append("\"key").append(i).append("\":\"value").append(i).append('"');
        }
        return preferences.append('}').toString();
    }

    // firstByte is the first byte of the response when the caller has read it already, -1 otherwise
    private static String readHttpResponse(InputStream in, int firstByte) throws Exception {
        final String headers = (firstByte < 0 ? "" : Character.toString(firstByte)) + QwpWireTestFixtures.readHttpHeaders(in);
        final Matcher contentLength = Pattern.compile("Content-Length: (\\d+)").matcher(headers);
        Assert.assertTrue("no Content-Length in: " + headers, contentLength.find());
        final int length = Integer.parseInt(contentLength.group(1));
        final byte[] body = in.readNBytes(length);
        Assert.assertEquals("truncated response: " + headers, length, body.length);
        return headers + new String(body, StandardCharsets.UTF_8);
    }

    private static void savePreferences(HttpClient httpClient, String preferences, SettingsStore.Mode mode, long version) {
        assertPreferencesRequest(httpClient, preferences, mode, version, HTTP_OK, "{\"status\":\"OK\"}\r\n");
    }

    // sends the request on the socket as it is, and returns the response
    private static String sendRawRequest(Socket socket, String request) throws Exception {
        socket.getOutputStream().write(request.getBytes(StandardCharsets.US_ASCII));
        return readHttpResponse(socket.getInputStream(), -1);
    }

    @Before
    public void setUp() {
        super.setUp();
        unchecked(() -> createDummyConfiguration());
        dbPath.parent().$();
    }

    @Test
    public void testEmojiPreferences() throws Exception {
        assertMemoryLeak(() -> {
            try (final ServerMain serverMain = ServerMain.create(root)) {
                serverMain.start();

                final SettingsStore settingsStore = serverMain.getEngine().getSettingsStore();
                try (HttpClient httpClient = HttpClientFactory.newPlainTextInstance(new DefaultHttpClientConfiguration())) {
                    savePreferences(httpClient, "{\"instance_name\":\"instance ❤️\",\"instance_desc\":\"desc\"}", OVERWRITE, 0L);
                    assertPreferencesStore(settingsStore, 1, "\"preferences\":{\"instance_name\":\"instance ❤️\",\"instance_desc\":\"desc\"}");

                    assertSettingsRequest(httpClient, "{" +
                            "\"config\":{" +
                            "\"release.type\":\"OSS\"," +
                            "\"release.version\":\"[DEVELOPMENT]\"," +
                            "\"http.settings.readonly\":false," +
                            "\"accepting.writes\":[\"http\", \"tcp\", \"pgwire\"]," +
                            "\"line.proto.support.versions\":[1,2,3]," +
                            "\"ilp.proto.transports\":[\"tcp\", \"http\"]," +
                            "\"posthog.enabled\":false," +
                            "\"posthog.api.key\":null," +
                            "\"cairo.max.file.name.length\":127" +
                            "}," +
                            "\"preferences.version\":1," +
                            "\"preferences\":{" +
                            "\"instance_name\":\"instance ❤️\"," +
                            "\"instance_desc\":\"desc\"" +
                            "}" +
                            "}");

                    savePreferences(httpClient, "{\"instance_name\":\"instance ❤️\",\"instance_desc\":\"desc \uD83D\uDE02\"}", OVERWRITE, 1L);
                    assertPreferencesStore(settingsStore, 2, "\"preferences\":{\"instance_name\":\"instance ❤️\",\"instance_desc\":\"desc \uD83D\uDE02\"}");

                    assertSettingsRequest(httpClient, "{" +
                            "\"config\":{" +
                            "\"release.type\":\"OSS\"," +
                            "\"release.version\":\"[DEVELOPMENT]\"," +
                            "\"http.settings.readonly\":false," +
                            "\"accepting.writes\":[\"http\", \"tcp\", \"pgwire\"]," +
                            "\"line.proto.support.versions\":[1,2,3]," +
                            "\"ilp.proto.transports\":[\"tcp\", \"http\"]," +
                            "\"posthog.enabled\":false," +
                            "\"posthog.api.key\":null," +
                            "\"cairo.max.file.name.length\":127" +
                            "}," +
                            "\"preferences.version\":2," +
                            "\"preferences\":{" +
                            "\"instance_name\":\"instance ❤️\"," +
                            "\"instance_desc\":\"desc \uD83D\uDE02\"" +
                            "}" +
                            "}");
                }
            }
        });
    }

    @Test
    public void testFragmentedPreferences() throws Exception {
        assertMemoryLeak(() -> {
            Rnd rnd = TestUtils.generateRandom(LOG);
            try (final ServerMain serverMain = ServerMain.create(root, new HashMap<>() {{
                put(DEBUG_FORCE_SEND_FRAGMENTATION_CHUNK_SIZE.getEnvVarName(), Integer.toString(Math.max(1, rnd.nextInt(1024))));
                put(DEBUG_FORCE_RECV_FRAGMENTATION_CHUNK_SIZE.getEnvVarName(), Integer.toString(Math.max(1, rnd.nextInt(1024))));
            }})
            ) {
                serverMain.start();

                final SettingsStore settingsStore = serverMain.getEngine().getSettingsStore();
                try (HttpClient httpClient = HttpClientFactory.newPlainTextInstance(new DefaultHttpClientConfiguration())) {
                    savePreferences(httpClient, "{\"instance_name\":\"instance1\",\"instance_desc\":\"desc1\"}", OVERWRITE, 0L);
                    assertPreferencesStore(settingsStore, 1, "\"preferences\":{\"instance_name\":\"instance1\",\"instance_desc\":\"desc1\"}");

                    final StringSink sink = new StringSink();
                    for (int i = 0; i < 5; i++) {
                        sink.put("\"key").put(i).put("\":\"value").put(i).put("\",");
                    }
                    sink.clear(sink.length() - 1);

                    savePreferences(httpClient, "{" + sink + ",\"instance_desc\":\"desc222\"}", MERGE, 1L);
                    assertPreferencesStore(settingsStore, 2, "\"preferences\":{" +
                            "\"instance_name\":\"instance1\"," +
                            "\"instance_desc\":\"desc222\"," +
                            sink +
                            "}");

                    assertSettingsRequest(httpClient, "{" +
                            "\"config\":{" +
                            "\"release.type\":\"OSS\"," +
                            "\"release.version\":\"[DEVELOPMENT]\"," +
                            "\"http.settings.readonly\":false," +
                            "\"accepting.writes\":[\"http\", \"tcp\", \"pgwire\"]," +
                            "\"line.proto.support.versions\":[1,2,3]," +
                            "\"ilp.proto.transports\":[\"tcp\", \"http\"]," +
                            "\"posthog.enabled\":false," +
                            "\"posthog.api.key\":null," +
                            "\"cairo.max.file.name.length\":127" +
                            "}," +
                            "\"preferences.version\":2," +
                            "\"preferences\":{" +
                            "\"instance_name\":\"instance1\"," +
                            "\"instance_desc\":\"desc222\"," +
                            sink +
                            "}" +
                            "}"
                    );
                }
            }
        });
    }

    @Test
    public void testInvalidPreferencesVersion() throws Exception {
        assertMemoryLeak(() -> {
            try (final ServerMain serverMain = ServerMain.create(root)) {
                serverMain.start();

                final SettingsStore settingsStore = serverMain.getEngine().getSettingsStore();
                try (HttpClient httpClient = HttpClientFactory.newPlainTextInstance(new DefaultHttpClientConfiguration())) {
                    testInvalidPreferencesVersion(httpClient, settingsStore, "v1");
                    testInvalidPreferencesVersion(httpClient, settingsStore, "");
                    testInvalidPreferencesVersion(httpClient, settingsStore, "5xyz");
                }
            }
        });
    }

    @Test
    public void testLineProtocolVersionResponse() throws Exception {
        assertMemoryLeak(() -> {
            try (final ServerMain serverMain = new ServerMain(getServerMainArgs())) {
                serverMain.start();

                try (HttpClient httpClient = HttpClientFactory.newPlainTextInstance(new DefaultHttpClientConfiguration())) {
                    final HttpClient.Request request = httpClient.newRequest("localhost", HTTP_PORT);
                    request.GET().url("/settings");
                    try (HttpClient.ResponseHeaders responseHeaders = request.send();
                         AbstractLineHttpSender.JsonSettingsParser parser = new AbstractLineHttpSender.JsonSettingsParser()) {
                        responseHeaders.await();
                        assertEquals(String.valueOf(200), responseHeaders.getStatusCode().asAsciiCharSequence());
                        parser.parse(responseHeaders.getResponse());
                        Assert.assertEquals(PROTOCOL_VERSION_V3, parser.getDefaultProtocolVersion());
                    }
                }
            }
        });
    }

    @Test
    public void testMergePreferences() throws Exception {
        assertMemoryLeak(() -> {
            try (final ServerMain serverMain = ServerMain.create(root)) {
                serverMain.start();

                final SettingsStore settingsStore = serverMain.getEngine().getSettingsStore();
                try (HttpClient httpClient = HttpClientFactory.newPlainTextInstance(new DefaultHttpClientConfiguration())) {
                    savePreferences(httpClient, "{\"instance_name\":\"instance1\",\"instance_desc\":\"desc1\"}", OVERWRITE, 0L);
                    assertPreferencesStore(settingsStore, 1, "\"preferences\":{\"instance_name\":\"instance1\",\"instance_desc\":\"desc1\"}");

                    savePreferences(httpClient, "{\"key1\":\"value1\",\"instance_desc\":\"desc222\"}", MERGE, 1L);
                    assertPreferencesStore(settingsStore, 2, "\"preferences\":{\"instance_name\":\"instance1\",\"instance_desc\":\"desc222\",\"key1\":\"value1\"}");

                    assertSettingsRequest(httpClient, "{" +
                            "\"config\":{" +
                            "\"release.type\":\"OSS\"," +
                            "\"release.version\":\"[DEVELOPMENT]\"," +
                            "\"http.settings.readonly\":false," +
                            "\"accepting.writes\":[\"http\", \"tcp\", \"pgwire\"]," +
                            "\"line.proto.support.versions\":[1,2,3]," +
                            "\"ilp.proto.transports\":[\"tcp\", \"http\"]," +
                            "\"posthog.enabled\":false," +
                            "\"posthog.api.key\":null," +
                            "\"cairo.max.file.name.length\":127" +
                            "}," +
                            "\"preferences.version\":2," +
                            "\"preferences\":{" +
                            "\"instance_name\":\"instance1\"," +
                            "\"instance_desc\":\"desc222\"," +
                            "\"key1\":\"value1\"" +
                            "}" +
                            "}");
                }
            }
        });
    }

    @Test
    public void testNonASCIIPreferences() throws Exception {
        assertMemoryLeak(() -> {
            try (final ServerMain serverMain = ServerMain.create(root)) {
                serverMain.start();

                final SettingsStore settingsStore = serverMain.getEngine().getSettingsStore();
                try (HttpClient httpClient = HttpClientFactory.newPlainTextInstance(new DefaultHttpClientConfiguration())) {
                    savePreferences(httpClient, "{\"instance_name\":\"ветер\",\"instance_desc\":\"HŐMÉRSÉKLET\"}", OVERWRITE, 0L);
                    assertPreferencesStore(settingsStore, 1, "\"preferences\":{\"instance_name\":\"ветер\",\"instance_desc\":\"HŐMÉRSÉKLET\"}");

                    assertSettingsRequest(httpClient, "{" +
                            "\"config\":{" +
                            "\"release.type\":\"OSS\"," +
                            "\"release.version\":\"[DEVELOPMENT]\"," +
                            "\"http.settings.readonly\":false," +
                            "\"accepting.writes\":[\"http\", \"tcp\", \"pgwire\"]," +
                            "\"line.proto.support.versions\":[1,2,3]," +
                            "\"ilp.proto.transports\":[\"tcp\", \"http\"]," +
                            "\"posthog.enabled\":false," +
                            "\"posthog.api.key\":null," +
                            "\"cairo.max.file.name.length\":127" +
                            "}," +
                            "\"preferences.version\":1," +
                            "\"preferences\":{" +
                            "\"instance_name\":\"ветер\"," +
                            "\"instance_desc\":\"HŐMÉRSÉKLET\"" +
                            "}" +
                            "}");

                    savePreferences(httpClient, "{\"instance_name\":\"金融\",\"instance_desc\":\"ファイナンス\"}", OVERWRITE, 1L);
                    assertPreferencesStore(settingsStore, 2, "\"preferences\":{\"instance_name\":\"金融\",\"instance_desc\":\"ファイナンス\"}");

                    assertSettingsRequest(httpClient, "{" +
                            "\"config\":{" +
                            "\"release.type\":\"OSS\"," +
                            "\"release.version\":\"[DEVELOPMENT]\"," +
                            "\"http.settings.readonly\":false," +
                            "\"accepting.writes\":[\"http\", \"tcp\", \"pgwire\"]," +
                            "\"line.proto.support.versions\":[1,2,3]," +
                            "\"ilp.proto.transports\":[\"tcp\", \"http\"]," +
                            "\"posthog.enabled\":false," +
                            "\"posthog.api.key\":null," +
                            "\"cairo.max.file.name.length\":127" +
                            "}," +
                            "\"preferences.version\":2," +
                            "\"preferences\":{" +
                            "\"instance_name\":\"金融\"," +
                            "\"instance_desc\":\"ファイナンス\"" +
                            "}" +
                            "}");
                }
            }
        });
    }

    @Test
    public void testOutOfDatePreferences() throws Exception {
        assertMemoryLeak(() -> {
            try (final ServerMain serverMain = ServerMain.create(root)) {
                serverMain.start();

                final SettingsStore settingsStore = serverMain.getEngine().getSettingsStore();
                try (HttpClient httpClient = HttpClientFactory.newPlainTextInstance(new DefaultHttpClientConfiguration())) {
                    savePreferences(httpClient, "{\"instance_name\":\"instance1\",\"instance_desc\":\"desc1\"}", MERGE, 0L);
                    assertPreferencesStore(settingsStore, 1, "\"preferences\":{\"instance_name\":\"instance1\",\"instance_desc\":\"desc1\"}");

                    savePreferences(httpClient, "{\"key1\":\"value1\",\"instance_desc\":\"desc222\"}", MERGE, 1L);
                    assertPreferencesStore(settingsStore, 2, "\"preferences\":{\"instance_name\":\"instance1\",\"instance_desc\":\"desc222\",\"key1\":\"value1\"}");

                    // out of date version rejected
                    assertPreferencesRequest(httpClient, "{\"key1\":\"value111\",\"instance_desc\":\"desc222\"}", MERGE, 1L,
                            HTTP_CONFLICT, "{\"error\":\"preferences view is out of date [currentVersion=2, expectedVersion=1]\"}\r\n");
                    assertPreferencesStore(settingsStore, 2, "\"preferences\":{\"instance_name\":\"instance1\",\"instance_desc\":\"desc222\",\"key1\":\"value1\"}");

                    // same update based on latest version accepted
                    savePreferences(httpClient, "{\"key1\":\"value111\",\"instance_desc\":\"desc222\"}", MERGE, 2L);
                    assertPreferencesStore(settingsStore, 3, "\"preferences\":{\"instance_name\":\"instance1\",\"instance_desc\":\"desc222\",\"key1\":\"value111\"}");

                    assertSettingsRequest(httpClient, "{" +
                            "\"config\":{" +
                            "\"release.type\":\"OSS\"," +
                            "\"release.version\":\"[DEVELOPMENT]\"," +
                            "\"http.settings.readonly\":false," +
                            "\"accepting.writes\":[\"http\", \"tcp\", \"pgwire\"]," +
                            "\"line.proto.support.versions\":[1,2,3]," +
                            "\"ilp.proto.transports\":[\"tcp\", \"http\"]," +
                            "\"posthog.enabled\":false," +
                            "\"posthog.api.key\":null," +
                            "\"cairo.max.file.name.length\":127" +
                            "}," +
                            "\"preferences.version\":3," +
                            "\"preferences\":{" +
                            "\"instance_name\":\"instance1\"," +
                            "\"instance_desc\":\"desc222\"," +
                            "\"key1\":\"value111\"" +
                            "}" +
                            "}");
                }
            }
        });
    }

    @Test
    public void testOverwritePreferences() throws Exception {
        assertMemoryLeak(() -> {
            try (final ServerMain serverMain = ServerMain.create(root)) {
                serverMain.start();

                final SettingsStore settingsStore = serverMain.getEngine().getSettingsStore();
                try (HttpClient httpClient = HttpClientFactory.newPlainTextInstance(new DefaultHttpClientConfiguration())) {
                    savePreferences(httpClient, "{\"instance_name\":\"instance1\",\"instance_desc\":\"desc1\"}", OVERWRITE, 0L);
                    assertPreferencesStore(settingsStore, 1, "\"preferences\":{\"instance_name\":\"instance1\",\"instance_desc\":\"desc1\"}");

                    savePreferences(httpClient, "{\"key1\":\"value1\",\"instance_desc\":\"desc222\"}", OVERWRITE, 1L);
                    assertPreferencesStore(settingsStore, 2, "\"preferences\":{\"key1\":\"value1\",\"instance_desc\":\"desc222\"}");

                    assertSettingsRequest(httpClient, "{" +
                            "\"config\":{" +
                            "\"release.type\":\"OSS\"," +
                            "\"release.version\":\"[DEVELOPMENT]\"," +
                            "\"http.settings.readonly\":false," +
                            "\"accepting.writes\":[\"http\", \"tcp\", \"pgwire\"]," +
                            "\"line.proto.support.versions\":[1,2,3]," +
                            "\"ilp.proto.transports\":[\"tcp\", \"http\"]," +
                            "\"posthog.enabled\":false," +
                            "\"posthog.api.key\":null," +
                            "\"cairo.max.file.name.length\":127" +
                            "}," +
                            "\"preferences.version\":2," +
                            "\"preferences\":{" +
                            "\"key1\":\"value1\"," +
                            "\"instance_desc\":\"desc222\"" +
                            "}" +
                            "}");
                }
            }
        });
    }

    @Test
    public void testPreferencesBadMethod() throws Exception {
        assertMemoryLeak(() -> {
            try (final ServerMain serverMain = ServerMain.create(root)) {
                serverMain.start();

                final SettingsStore settingsStore = serverMain.getEngine().getSettingsStore();
                try (HttpClient httpClient = HttpClientFactory.newPlainTextInstance(new DefaultHttpClientConfiguration())) {
                    final HttpClient.Request request = httpClient.newRequest("localhost", HTTP_PORT).DELETE()
                            .url("/settings?version=" + 0L).withContent().put("{\"instance_name\":\"instance1\",\"instance_desc\":\"desc1\"}");
                    ClientHttpUtils.assertResponse(request, HTTP_BAD_METHOD, "Method DELETE not supported\r\n");
                    assertPreferencesStore(settingsStore, 0, "\"preferences\":{}");

                    assertSettingsRequest(httpClient, "{" +
                            "\"config\":{" +
                            "\"release.type\":\"OSS\"," +
                            "\"release.version\":\"[DEVELOPMENT]\"," +
                            "\"http.settings.readonly\":false," +
                            "\"accepting.writes\":[\"http\", \"tcp\", \"pgwire\"]," +
                            "\"line.proto.support.versions\":[1,2,3]," +
                            "\"ilp.proto.transports\":[\"tcp\", \"http\"]," +
                            "\"posthog.enabled\":false," +
                            "\"posthog.api.key\":null," +
                            "\"cairo.max.file.name.length\":127" +
                            "}," +
                            "\"preferences.version\":0," +
                            "\"preferences\":{" +
                            "}" +
                            "}");
                }
            }
        });
    }

    @Test
    public void testPreferencesConcurrentGetAndPut() throws Exception {
        // GET /settings must return the version and the preferences of one save while others run
        final int readers = 3;
        final int updates = 80;
        final Pattern versionAndPreferences = Pattern.compile("\"preferences\\.version\":(\\d+),\"preferences\":(\\{.*})}$");
        assertMemoryLeak(() -> {
            try (final ServerMain serverMain = ServerMain.create(root)) {
                serverMain.start();

                final AtomicBoolean isWriterDone = new AtomicBoolean();
                TestUtils.runConcurrently(1 + readers, thread -> unchecked(() -> {
                    try (Socket socket = new Socket("localhost", HTTP_PORT)) {
                        socket.setSoTimeout(30_000);
                        if (thread == 0) {
                            for (int version = 0; version < updates; version++) {
                                final String preferences = "{\"v\":\"" + (version + 1) + "\"}";
                                final String response = sendRawRequest(socket, "PUT /settings?version=" + version + " HTTP/1.1\r\nHost: localhost:" + HTTP_PORT
                                        + "\r\nContent-Length: " + preferences.length() + "\r\n\r\n" + preferences);
                                TestUtils.assertContains(response, "HTTP/1.1 200");
                            }
                        } else {
                            // at least one read, however fast the writer is
                            do {
                                final String response = sendRawRequest(socket, "GET /settings HTTP/1.1\r\nHost: localhost:" + HTTP_PORT + "\r\n\r\n");
                                final Matcher matcher = versionAndPreferences.matcher(response);
                                Assert.assertTrue("no version and preferences in: " + response, matcher.find());
                                final String version = matcher.group(1);
                                Assert.assertEquals("torn GET /settings response", version.equals("0") ? "{}" : "{\"v\":\"" + version + "\"}", matcher.group(2));
                            } while (!isWriterDone.get());
                        }
                    } finally {
                        if (thread == 0) {
                            isWriterDone.set(true);
                        }
                    }
                }));
                assertPreferencesStore(serverMain.getEngine().getSettingsStore(), updates, "\"preferences\":{\"v\":\"" + updates + "\"}");
            }
        });
    }

    @Test
    public void testPreferencesConcurrentPutRequests() throws Exception {
        // Each HTTP worker/fiber selector must own its own SettingsProcessor so concurrent
        // PUT /settings requests cannot clobber each other's buffered payload or size counter.
        final int rounds = 30;
        final String payloadA = "{\"a\":\"" + "A".repeat(16_000) + "\"}";
        final String payloadB = "{\"b\":\"" + "B".repeat(16_000) + "\"}";
        final String oversized = "{\"big\":\"" + "X".repeat(70_000) + "\"}";
        assertMemoryLeak(() -> {
            try (final ServerMain serverMain = ServerMain.create(root)) {
                serverMain.start();
                final SettingsStore settingsStore = serverMain.getEngine().getSettingsStore();

                // Part 1: concurrent valid PUT requests must never corrupt stored preferences
                for (int r = 0; r < rounds; r++) {
                    final long version = settingsStore.getVersion();
                    final AtomicInteger okCount = new AtomicInteger();
                    final AtomicInteger conflictCount = new AtomicInteger();
                    TestUtils.runConcurrently(2, thread -> {
                        try (
                                HttpClient httpClient = HttpClientFactory.newPlainTextInstance(new DefaultHttpClientConfiguration());
                                HttpClient.ResponseHeaders headers = newPreferencesRequest(httpClient, thread == 0 ? payloadA : payloadB, OVERWRITE, version, null, null).send()
                        ) {
                            headers.await();
                            final int status = Integer.parseInt(headers.getStatusCode().toString());
                            if (status == HTTP_OK) {
                                ClientHttpUtils.assertChunkedBody(headers, "{\"status\":\"OK\"}\r\n");
                                okCount.incrementAndGet();
                            } else {
                                Assert.assertEquals(HTTP_CONFLICT, status);
                                ClientHttpUtils.assertChunkedBodyContains(headers, "preferences view is out of date");
                                conflictCount.incrementAndGet();
                            }
                        }
                    });
                    Assert.assertEquals("round " + r + " okCount", 1, okCount.get());
                    Assert.assertEquals("round " + r + " conflictCount", 1, conflictCount.get());
                    sink.clear();
                    settingsStore.exportPreferences(sink);
                    final String exported = sink.toString();
                    Assert.assertTrue(
                            "corrupted preferences on round " + r + " (len=" + exported.length() + ")",
                            exported.equals("\"preferences\":" + payloadA) || exported.equals("\"preferences\":" + payloadB)
                    );
                }

                // Part 2: concurrent oversized PUT and small valid PUT must enforce 413 and 200 independently
                final String expectedTooLarge = "{\"error\":\"preferences request is too large [size="
                        + oversized.length() + ", maxSize=65536] (raise cairo.preferences.max.size)\"}\r\n";
                for (int r = 0; r < rounds; r++) {
                    final long version = settingsStore.getVersion();
                    final String small = "{\"ok\":\"r" + r + "\"}";
                    TestUtils.runConcurrently(2, thread -> {
                        try (HttpClient httpClient = HttpClientFactory.newPlainTextInstance(new DefaultHttpClientConfiguration())) {
                            if (thread == 0) {
                                assertPreferencesRequest(httpClient, oversized, OVERWRITE, version, HTTP_ENTITY_TOO_LARGE, expectedTooLarge);
                            } else {
                                savePreferences(httpClient, small, OVERWRITE, version);
                            }
                        }
                    });
                    assertPreferencesStore(settingsStore, (int) version + 1, "\"preferences\":" + small);
                }
            }
        });
    }

    @Test
    public void testPreferencesDroppedOnStartupBeyondLimits() throws Exception {
        // preferences stored beyond the limits, such as by an earlier version, do not load: the
        // server starts with the ones that fit, and the next save deletes the rest
        assertMemoryLeak(() -> {
            try (final ServerMain serverMain = ServerMain.create(root)) {
                serverMain.start();
                try (HttpClient httpClient = HttpClientFactory.newPlainTextInstance(new DefaultHttpClientConfiguration())) {
                    savePreferences(httpClient, "{\"instance_name\":\"instance1\",\"instance_desc\":\"desc1\",\"key1\":\"value1\"}", OVERWRITE, 0L);
                }
            }

            final LogCapture capture = new LogCapture();
            capture.start();
            try (final ServerMain serverMain = ServerMain.create(root, new HashMap<>() {{
                put(PropertyKey.CAIRO_PREFERENCES_MAX_ENTRIES.getEnvVarName(), "2");
            }})) {
                serverMain.start();
                capture.waitFor(PREFERENCES_DROPPED + " [loaded=2, dropped=1, maxEntries=2, maxSize=65536]");
                try (HttpClient httpClient = HttpClientFactory.newPlainTextInstance(new DefaultHttpClientConfiguration())) {
                    assertSettingsRequest(httpClient, ossSettings(1, "{\"instance_name\":\"instance1\",\"instance_desc\":\"desc1\"}"));
                    savePreferences(httpClient, "{\"instance_desc\":\"desc2\"}", MERGE, 1L);
                    assertSettingsRequest(httpClient, ossSettings(2, "{\"instance_name\":\"instance1\",\"instance_desc\":\"desc2\"}"));
                }
            } finally {
                capture.stop();
            }

            // the save deleted the dropped preference from disk
            try (final ServerMain serverMain = ServerMain.create(root)) {
                serverMain.start();
                try (HttpClient httpClient = HttpClientFactory.newPlainTextInstance(new DefaultHttpClientConfiguration())) {
                    assertSettingsRequest(httpClient, ossSettings(2, "{\"instance_name\":\"instance1\",\"instance_desc\":\"desc2\"}"));
                }
            }
        });
    }

    @Test
    public void testPreferencesFirstSaveFailsOnFullDisk() throws Exception {
        // the disk has room for the file of the first save ever, but not for its content: the client gets an error,
        // and the server must start again without any preferences, although the empty file is still there
        final String preferences = "{\"instance_name\":\"instance1\"}";
        final FilesFacade ff = new TestFilesFacadeImpl() {
            private volatile long preferencesFd = -1;

            @Override
            public boolean allocate(long fd, long size) {
                return fd != preferencesFd && super.allocate(fd, size);
            }

            @Override
            public long openRW(LPSZ name, int opts) {
                final long fd = super.openRW(name, opts);
                if (Utf8s.endsWithAscii(name, SettingsStore.PREFERENCES_FILE_NAME)) {
                    preferencesFd = fd;
                }
                return fd;
            }
        };
        assertMemoryLeak(() -> {
            try (
                    final TestServerMain ignore = startWithEnvVariables(ff);
                    HttpClient httpClient = HttpClientFactory.newPlainTextInstance(new DefaultHttpClientConfiguration())
            ) {
                assertPreferencesRequestFails(httpClient, preferences, OVERWRITE, 0L, "{\"error\":\"No space left");
                assertSettingsRequest(httpClient, ossSettings(0, "{}"));
            }
            final File file = new File(root, "db/" + SettingsStore.PREFERENCES_FILE_NAME);
            Assert.assertTrue("the failed save must leave the file, or this test shows nothing", file.exists());

            try (
                    final TestServerMain ignore = startWithEnvVariables();
                    HttpClient httpClient = HttpClientFactory.newPlainTextInstance(new DefaultHttpClientConfiguration())
            ) {
                assertSettingsRequest(httpClient, ossSettings(0, "{}"));
                savePreferences(httpClient, preferences, OVERWRITE, 0L);
                assertSettingsRequest(httpClient, ossSettings(1, preferences));
            }
        });
    }

    @Test
    public void testPreferencesGetReadsStoreInOneStep() throws Exception {
        // This store saves after each read, as another client could. If GET /settings read the version and the
        // preferences in two steps, it would return the version of one save with the preferences of another.
        assertMemoryLeak(() -> {
            try (
                    SettingsStore store = new SavingSettingsStore(new DefaultTestCairoConfiguration(temp.newFolder().getAbsolutePath()));
                    TestServerMain serverMain = new TestServerMain(new Bootstrap(getServerMainArgs()) {
                        @Override
                        public CairoEngine newCairoEngine() {
                            return new CairoEngine(getConfiguration().getCairoConfiguration(), new QdbrWalLocker(), true, getDurabilityFailureHandler()) {
                                @Override
                                public @NotNull SettingsStore getSettingsStore() {
                                    return store;
                                }
                            };
                        }
                    });
                    HttpClient httpClient = HttpClientFactory.newPlainTextInstance(new DefaultHttpClientConfiguration())
            ) {
                serverMain.start();
                assertSettingsRequest(httpClient, ossSettings(0, "{}"));
                assertSettingsRequest(httpClient, ossSettings(1, "{\"v\":\"1\"}"));
                assertSettingsRequest(httpClient, ossSettings(2, "{\"v\":\"2\"}"));
            }
        });
    }

    @Test
    public void testPreferencesInvalidDocumentChangesNothing() throws Exception {
        final String stored = "{\"instance_name\":\"instance1\",\"instance_desc\":\"desc1\"}";
        final String[][] documents = {
                // an update that is not a whole object must not delete the preferences it does not name
                {"", "Object expected"},
                {" \r\n", "Object expected"},
                {"{\"instance_name\":\"instance2\"", "Unterminated object"},
                {"{\"instance_name\":\"instance2\",", "Unterminated object"},
                {"{\"instance_name\":\"instance2\",\"tags\":[\"eu\",\"main\"]}", "Arrays are not supported"},
                // GET /settings returns the strings as they came in, so they must be valid there: clients that cannot
                // read the response, such as the web console, do not start
                {"{\"instance_desc\":\"line 1\nline 2\"}", "Unescaped control character"},
                {"{\"instance_desc\":\"D:\\questdb\"}", "Invalid escape sequence"},
        };
        assertMemoryLeak(() -> {
            try (final ServerMain serverMain = ServerMain.create(root)) {
                serverMain.start();

                try (HttpClient httpClient = HttpClientFactory.newPlainTextInstance(new DefaultHttpClientConfiguration())) {
                    savePreferences(httpClient, stored, OVERWRITE, 0L);
                    for (String[] document : documents) {
                        for (SettingsStore.Mode mode : SettingsStore.Mode.values()) {
                            assertPreferencesRequestFails(httpClient, document[0], mode, 1L, "{\"error\":\"Malformed preferences message [error=" + document[1] + ", preferences=");
                            assertSettingsRequest(httpClient, ossSettings(1, stored));
                        }
                    }

                    // the same text, escaped
                    final String escaped = "{\"instance_desc\":\"line 1\\nline 2 in D:\\\\questdb\"}";
                    savePreferences(httpClient, escaped, OVERWRITE, 1L);
                    assertSettingsRequest(httpClient, ossSettings(2, escaped));
                    // the empty object still deletes all preferences
                    savePreferences(httpClient, "{}", OVERWRITE, 2L);
                    assertSettingsRequest(httpClient, ossSettings(3, "{}"));
                }
            }
        });
    }

    @Test
    public void testPreferencesLimitsAtServerDefaults() throws Exception {
        // 64 entries and 64 KiB
        assertMemoryLeak(() -> {
            try (final ServerMain serverMain = ServerMain.create(root)) {
                serverMain.start();

                final SettingsStore settingsStore = serverMain.getEngine().getSettingsStore();
                try (HttpClient httpClient = HttpClientFactory.newPlainTextInstance(new DefaultHttpClientConfiguration())) {
                    final String maxEntries = preferencesWithEntries(64);
                    savePreferences(httpClient, maxEntries, OVERWRITE, 0L);
                    assertPreferencesStore(settingsStore, 1, "\"preferences\":" + maxEntries);
                    assertPreferencesRequest(httpClient, preferencesWithEntries(65), OVERWRITE, 1L, HTTP_BAD_REQUEST,
                            "{\"error\":\"too many preferences [entries=65, maxEntries=64] (raise cairo.preferences.max.entries)\"}\r\n");
                    assertPreferencesStore(settingsStore, 1, "\"preferences\":" + maxEntries);

                    final String maxSize = preferencesOfSize(65_536);
                    savePreferences(httpClient, maxSize, OVERWRITE, 1L);
                    assertPreferencesStore(settingsStore, 2, "\"preferences\":" + maxSize);
                    assertPreferencesRequest(httpClient, preferencesOfSize(65_537), OVERWRITE, 2L, HTTP_ENTITY_TOO_LARGE,
                            "{\"error\":\"preferences request is too large [size=65537, maxSize=65536] (raise cairo.preferences.max.size)\"}\r\n");
                    // a small request that would make the stored preferences too large, 7 bytes larger
                    assertPreferencesRequest(httpClient, "{\"a\":\"\"}", MERGE, 2L, HTTP_BAD_REQUEST,
                            "{\"error\":\"preferences are too large [size=65543, maxSize=65536] (raise cairo.preferences.max.size)\"}\r\n");
                    assertPreferencesStore(settingsStore, 2, "\"preferences\":" + maxSize);
                }
            }
        });
    }

    @Test
    public void testPreferencesLimitsOverHttp() throws Exception {
        assertMemoryLeak(() -> {
            try (final ServerMain serverMain = ServerMain.create(root, new HashMap<>() {{
                put(PropertyKey.CAIRO_PREFERENCES_MAX_ENTRIES.getEnvVarName(), "2");
                put(PropertyKey.CAIRO_PREFERENCES_MAX_SIZE.getEnvVarName(), "53");
            }})) {
                serverMain.start();

                try (HttpClient httpClient = HttpClientFactory.newPlainTextInstance(new DefaultHttpClientConfiguration())) {
                    savePreferences(httpClient, "{\"instance_name\":\"instance1\"}", MERGE, 0L);
                    assertPreferencesRequest(httpClient, "{\"key1\":\"value1\",\"key2\":\"value2\"}", MERGE, 1L, HTTP_BAD_REQUEST,
                            "{\"error\":\"too many preferences [entries=3, maxEntries=2] (raise cairo.preferences.max.entries)\"}\r\n");
                    // {"instance_name":"instance1","instance_desc":"description"} takes 59 bytes
                    assertPreferencesRequest(httpClient, "{\"instance_desc\":\"description\"}", MERGE, 1L, HTTP_BAD_REQUEST,
                            "{\"error\":\"preferences are too large [size=59, maxSize=53] (raise cairo.preferences.max.size)\"}\r\n");
                    assertSettingsRequest(httpClient, ossSettings(1, "{\"instance_name\":\"instance1\"}"));

                    // {"instance_name":"instance1","instance_desc":"desc1"} takes 53 bytes
                    savePreferences(httpClient, "{\"instance_desc\":\"desc1\"}", MERGE, 1L);
                    assertSettingsRequest(httpClient, ossSettings(2, "{\"instance_name\":\"instance1\",\"instance_desc\":\"desc1\"}"));
                }
            }
        });
    }

    @Test
    public void testPreferencesMalformedJson() throws Exception {
        assertMemoryLeak(() -> {
            try (final ServerMain serverMain = ServerMain.create(root)) {
                serverMain.start();

                final SettingsStore settingsStore = serverMain.getEngine().getSettingsStore();
                try (HttpClient httpClient = HttpClientFactory.newPlainTextInstance(new DefaultHttpClientConfiguration())) {
                    final String missingQuote = "{\"instance_name:\"instance1\",\"instance_desc\":\"desc1\"}";
                    assertPreferencesRequest(httpClient, missingQuote, MERGE, 0L,
                            HTTP_BAD_REQUEST, "{\"error\":\"Malformed preferences message [error=Unexpected symbol, preferences={\\\"instance_name:\\\"instance1\\\",\\\"instance_desc\\\":\\\"desc1\\\"}]\"}\r\n");
                    assertPreferencesStore(settingsStore, 0, "\"preferences\":{}");

                    assertSettingsRequest(httpClient, "{" +
                            "\"config\":{" +
                            "\"release.type\":\"OSS\"," +
                            "\"release.version\":\"[DEVELOPMENT]\"," +
                            "\"http.settings.readonly\":false," +
                            "\"accepting.writes\":[\"http\", \"tcp\", \"pgwire\"]," +
                            "\"line.proto.support.versions\":[1,2,3]," +
                            "\"ilp.proto.transports\":[\"tcp\", \"http\"]," +
                            "\"posthog.enabled\":false," +
                            "\"posthog.api.key\":null," +
                            "\"cairo.max.file.name.length\":127" +
                            "}," +
                            "\"preferences.version\":0," +
                            "\"preferences\":{" +
                            "}" +
                            "}");
                }
            }
        });
    }

    @Test
    public void testPreferencesPersisted() throws Exception {
        assertMemoryLeak(() -> {
            try (final ServerMain serverMain = ServerMain.create(root)) {
                serverMain.start();

                final SettingsStore settingsStore = serverMain.getEngine().getSettingsStore();
                try (HttpClient httpClient = HttpClientFactory.newPlainTextInstance(new DefaultHttpClientConfiguration())) {
                    savePreferences(httpClient, "{\"instance_name\":\"instance1\",\"instance_desc\":\"desc1\"}", OVERWRITE, 0L);
                    assertPreferencesStore(settingsStore, 1, "\"preferences\":{\"instance_name\":\"instance1\",\"instance_desc\":\"desc1\"}");
                }
            }

            // restart
            try (final ServerMain serverMain = ServerMain.create(root)) {
                serverMain.start();

                final SettingsStore settingsStore = serverMain.getEngine().getSettingsStore();
                try (HttpClient httpClient = HttpClientFactory.newPlainTextInstance(new DefaultHttpClientConfiguration())) {
                    assertPreferencesStore(settingsStore, 1, "\"preferences\":{\"instance_name\":\"instance1\",\"instance_desc\":\"desc1\"}");

                    savePreferences(httpClient, "{\"key1\":\"value1\",\"instance_desc\":\"desc222\"}", MERGE, 1L);
                    assertPreferencesStore(settingsStore, 2, "\"preferences\":{\"instance_name\":\"instance1\",\"instance_desc\":\"desc222\",\"key1\":\"value1\"}");
                }
            }

            // restart again
            try (final ServerMain serverMain = ServerMain.create(root)) {
                serverMain.start();

                final SettingsStore settingsStore = serverMain.getEngine().getSettingsStore();
                try (HttpClient httpClient = HttpClientFactory.newPlainTextInstance(new DefaultHttpClientConfiguration())) {
                    assertPreferencesStore(settingsStore, 2, "\"preferences\":{\"instance_name\":\"instance1\",\"instance_desc\":\"desc222\",\"key1\":\"value1\"}");

                    assertSettingsRequest(httpClient, "{" +
                            "\"config\":" +
                            "{\"release.type\":\"OSS\"," +
                            "\"release.version\":\"[DEVELOPMENT]\"," +
                            "\"http.settings.readonly\":false," +
                            "\"accepting.writes\":[\"http\", \"tcp\", \"pgwire\"]," +
                            "\"line.proto.support.versions\":[1,2,3]," +
                            "\"ilp.proto.transports\":[\"tcp\", \"http\"]," +
                            "\"posthog.enabled\":false," +
                            "\"posthog.api.key\":null," +
                            "\"cairo.max.file.name.length\":127}," +
                            "\"preferences.version\":2," +
                            "\"preferences\":{" +
                            "\"instance_name\":\"instance1\"," +
                            "\"instance_desc\":\"desc222\"," +
                            "\"key1\":\"value1\"}" +
                            "}");
                }
            }
        });
    }

    @Test
    public void testPreferencesRequestTooLarge() throws Exception {
        // the limit applies to the request body however it arrives: with a Content-Length or
        // chunked, and in fragments of any size
        final String atLimit = "{\"instance_name\":\"instance1\",\"instance_desc\":\"desc1\"}";
        final String overLimit = "{\"instance_name\":\"instance1\",\"instance_desc\":\"desc12\"}";
        final String tooLarge = "{\"error\":\"preferences request is too large [size=54, maxSize=53] (raise cairo.preferences.max.size)\"}\r\n";
        assertMemoryLeak(() -> {
            final Rnd rnd = TestUtils.generateRandom(LOG);
            try (final ServerMain serverMain = ServerMain.create(root, new HashMap<>() {{
                put(PropertyKey.CAIRO_PREFERENCES_MAX_SIZE.getEnvVarName(), "53");
                put(DEBUG_FORCE_RECV_FRAGMENTATION_CHUNK_SIZE.getEnvVarName(), Integer.toString(1 + rnd.nextInt(64)));
            }})) {
                serverMain.start();

                final SettingsStore settingsStore = serverMain.getEngine().getSettingsStore();
                try (HttpClient httpClient = HttpClientFactory.newPlainTextInstance(new DefaultHttpClientConfiguration())) {
                    assertPreferencesRequest(httpClient, overLimit, OVERWRITE, 0L, HTTP_ENTITY_TOO_LARGE, tooLarge);
                    assertPreferencesStore(settingsStore, 0, "\"preferences\":{}");
                    assertChunkedPreferencesRequest(httpClient, overLimit, MERGE, 0L, HTTP_ENTITY_TOO_LARGE, tooLarge);
                    assertPreferencesStore(settingsStore, 0, "\"preferences\":{}");

                    savePreferences(httpClient, atLimit, OVERWRITE, 0L);
                    assertPreferencesStore(settingsStore, 1, "\"preferences\":" + atLimit);
                    assertChunkedPreferencesRequest(httpClient, atLimit, MERGE, 1L, HTTP_OK, "{\"status\":\"OK\"}\r\n");
                    assertSettingsRequest(httpClient, ossSettings(2, atLimit));
                }

                // the rejected requests leave the connection usable; it takes a raw socket to tell,
                // because the requests above each open a connection of their own
                try (Socket socket = new Socket("localhost", HTTP_PORT)) {
                    socket.setSoTimeout(30_000);
                    final String put = "PUT /settings?version=2 HTTP/1.1\r\nHost: localhost:" + HTTP_PORT + "\r\n";
                    String response = sendRawRequest(socket, put + "Content-Length: " + overLimit.length() + "\r\n\r\n" + overLimit);
                    TestUtils.assertContains(response, "HTTP/1.1 413");
                    TestUtils.assertContains(response, tooLarge);
                    response = sendRawRequest(socket, put + "Transfer-Encoding: chunked\r\n\r\n"
                            + Integer.toHexString(overLimit.length()) + "\r\n" + overLimit + "\r\n0\r\n\r\n");
                    TestUtils.assertContains(response, "HTTP/1.1 413");
                    TestUtils.assertContains(response, tooLarge);
                    response = sendRawRequest(socket, put + "Content-Length: " + atLimit.length() + "\r\n\r\n" + atLimit);
                    TestUtils.assertContains(response, "HTTP/1.1 200");
                }
                assertPreferencesStore(settingsStore, 3, "\"preferences\":" + atLimit);
            }
        });
    }

    @Test
    public void testPreferencesRequestTooLargeDisconnected() throws Exception {
        // a client that sends more than the limit and disconnects before the end of its request
        final String atLimit = "{\"instance_name\":\"instance1\",\"instance_desc\":\"desc1\"}";
        final String bodyChunk = "x".repeat(512 * 1024);
        assertMemoryLeak(() -> {
            try (final ServerMain serverMain = ServerMain.create(root, new HashMap<>() {{
                put(PropertyKey.HTTP_WORKER_COUNT.getEnvVarName(), "1");
                put(PropertyKey.HTTP_RECV_BUFFER_SIZE.getEnvVarName(), "4096");
                put(PropertyKey.METRICS_ENABLED.getEnvVarName(), "true");
                put(PropertyKey.CAIRO_PREFERENCES_MAX_SIZE.getEnvVarName(), "53");
            }})) {
                serverMain.start();

                final SettingsStore settingsStore = serverMain.getEngine().getSettingsStore();
                final LongGauge connectionCount = serverMain.getEngine().getMetrics().httpMetrics().connectionCountGauge();
                final long bufferedBefore = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_UTF8_SINK);
                for (int i = 0; i < 3; i++) {
                    try (Socket socket = new Socket("localhost", HTTP_PORT)) {
                        TestUtils.assertEventually(() -> Assert.assertEquals(1, connectionCount.getValue()));
                        final OutputStream out = socket.getOutputStream();
                        out.write(("PUT /settings?version=0 HTTP/1.1\r\n" +
                                "Host: localhost:" + HTTP_PORT + "\r\n" +
                                "Content-Length: 1000000\r\n" +
                                "\r\n" +
                                "{\"instance_desc\":\"" + bodyChunk).getBytes(StandardCharsets.US_ASCII));
                        out.flush();
                    }
                    TestUtils.assertEventually(() -> Assert.assertEquals(0, connectionCount.getValue()));
                }

                final long bufferedAfter = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_UTF8_SINK);
                Assert.assertTrue("buffered " + (bufferedAfter - bufferedBefore) + " bytes more", bufferedAfter - bufferedBefore < 64 * 1024);

                try (HttpClient httpClient = HttpClientFactory.newPlainTextInstance(new DefaultHttpClientConfiguration())) {
                    assertSettingsRequest(httpClient, ossSettings(0, "{}"));
                    savePreferences(httpClient, atLimit, OVERWRITE, 0L);
                    assertPreferencesStore(settingsStore, 1, "\"preferences\":" + atLimit);
                }
            }
        });
    }

    @Test
    public void testPreferencesRequestTooLargeIsNotBuffered() throws Exception {
        // the server counts the bytes of a request far larger than the limit, but buffers none
        // of them past the limit
        final int requestSize = 64 * 1024 * 1024;
        assertMemoryLeak(() -> {
            try (final ServerMain serverMain = ServerMain.create(root)) {
                serverMain.start();

                final SettingsStore settingsStore = serverMain.getEngine().getSettingsStore();
                try (HttpClient httpClient = HttpClientFactory.newPlainTextInstance(new DefaultHttpClientConfiguration())) {
                    // the first update allocates a request buffer, which the server keeps with the pooled
                    // connection context; the check below leaves room for a second context's buffer
                    savePreferences(httpClient, "{\"instance_name\":\"instance1\"}", OVERWRITE, 0L);
                    final long bufferedBefore = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_UTF8_SINK);

                    final HttpClient.Request request = httpClient.newRequest("localhost", HTTP_PORT).PUT();
                    request.url("/settings?version=1").withContent().putAscii("{\"key\":\"");
                    final String block = "x".repeat(1024);
                    final int valueSize = requestSize - "{\"key\":\"\"}".length();
                    for (int i = 0, n = valueSize / block.length(); i < n; i++) {
                        request.putAscii(block);
                    }
                    request.putAscii(block.substring(0, valueSize % block.length())).putAscii("\"}");
                    ClientHttpUtils.assertResponse(request, HTTP_ENTITY_TOO_LARGE,
                            "{\"error\":\"preferences request is too large [size=" + requestSize + ", maxSize=65536] (raise cairo.preferences.max.size)\"}\r\n");

                    final long bufferedAfter = Unsafe.getMemUsedByTag(MemoryTag.NATIVE_DIRECT_UTF8_SINK);
                    Assert.assertTrue("buffered " + (bufferedAfter - bufferedBefore) + " bytes more", bufferedAfter - bufferedBefore < requestSize / 16);
                    assertPreferencesStore(settingsStore, 1, "\"preferences\":{\"instance_name\":\"instance1\"}");

                    savePreferences(httpClient, "{\"instance_name\":\"instance2\"}", OVERWRITE, 1L);
                    assertPreferencesStore(settingsStore, 2, "\"preferences\":{\"instance_name\":\"instance2\"}");
                }
            }
        });
    }

    @Test
    public void testPreferencesRequestTooLargeUnauthorized() throws Exception {
        // the server authorizes the request before it checks its size
        assertMemoryLeak(() -> {
            try (final ServerMain serverMain = ServerMain.create(root, new HashMap<>() {{
                put(PropertyKey.HTTP_SETTINGS_READONLY.getEnvVarName(), "true");
                put(PropertyKey.CAIRO_PREFERENCES_MAX_SIZE.getEnvVarName(), "2");
            }})) {
                serverMain.start();

                try (HttpClient httpClient = HttpClientFactory.newPlainTextInstance(new DefaultHttpClientConfiguration())) {
                    assertPreferencesRequest(httpClient, "{\"instance_name\":\"instance1\"}", OVERWRITE, 0L,
                            HTTP_UNAUTHORIZED, "{\"error\":\"The /settings endpoint is read-only\"}\r\n");
                }
            }
        });
    }

    @Test
    public void testPreferencesSaveFailsToWrite() throws Exception {
        // the client gets an error, and the failed update takes no effect: GET /settings does not return it, and the
        // limits do not count it. Either update fits in the default 64 KiB, but both together do not.
        final String failed = "{\"notes\":\"" + "x".repeat(40 * 1024) + "\"}";
        final String layout = "\"layout\":\"" + "y".repeat(30 * 1024) + "\"";
        final AtomicBoolean isFailing = new AtomicBoolean();
        final FilesFacade ff = new TestFilesFacadeImpl() {
            @Override
            public long openRW(LPSZ name, int opts) {
                return isFailing.get() && Utf8s.endsWithAscii(name, SettingsStore.PREFERENCES_FILE_NAME) ? -1 : super.openRW(name, opts);
            }
        };
        assertMemoryLeak(() -> {
            try (
                    final TestServerMain ignore = startWithEnvVariables(ff);
                    HttpClient httpClient = HttpClientFactory.newPlainTextInstance(new DefaultHttpClientConfiguration())
            ) {
                savePreferences(httpClient, "{\"instance_name\":\"instance1\"}", MERGE, 0L);

                isFailing.set(true);
                assertPreferencesRequestFails(httpClient, failed, MERGE, 1L, "{\"error\":\"could not open read-write [file=");
                isFailing.set(false);
                assertSettingsRequest(httpClient, ossSettings(1, "{\"instance_name\":\"instance1\"}"));

                savePreferences(httpClient, '{' + layout + '}', MERGE, 1L);
                assertSettingsRequest(httpClient, ossSettings(2, "{\"instance_name\":\"instance1\"," + layout + '}'));
            }
        });
    }

    @Test
    public void testPreferencesSlowReaderResumeSend() throws Exception {
        // PostPutProcessor.resumeSend must reload per-connection state from LV_POST_STATE so
        // interleaving another PUT /settings request on the same worker cannot clobber a parked response.
        final String over54 = "{\"instance_name\":\"instance1\",\"instance_desc\":\"desc12\"}";
        final String over60 = "{\"instance_name\":\"instance1\",\"instance_desc\":\"desc12345678\"}";
        assertMemoryLeak(() -> {
            try (final ServerMain serverMain = ServerMain.create(root, new HashMap<>() {{
                put(PropertyKey.HTTP_WORKER_COUNT.getEnvVarName(), "1");
                put(PropertyKey.CAIRO_PREFERENCES_MAX_SIZE.getEnvVarName(), "53");
                put(DEBUG_FORCE_SEND_FRAGMENTATION_CHUNK_SIZE.getEnvVarName(), "1");
            }})) {
                serverMain.start();

                for (int i = 0; i < 5; i++) {
                    // Case 1: parked HTTP 400 (version=v1) interleaved with another HTTP 400 (version=v2)
                    try (
                            Socket socketA = new Socket("localhost", HTTP_PORT);
                            Socket socketB = new Socket("localhost", HTTP_PORT)
                    ) {
                        socketA.setSoTimeout(30_000);
                        socketB.setSoTimeout(30_000);
                        final OutputStream outA = socketA.getOutputStream();

                        outA.write(("PUT /settings?version=v1 HTTP/1.1\r\nHost: localhost:" + HTTP_PORT + "\r\nContent-Length: 2\r\n\r\n{}")
                                .getBytes(StandardCharsets.US_ASCII));
                        outA.flush();
                        final int firstByteA = socketA.getInputStream().read();
                        Assert.assertEquals('H', firstByteA);

                        final String respB = sendRawRequest(socketB, "PUT /settings?version=v2 HTTP/1.1\r\nHost: localhost:" + HTTP_PORT + "\r\nContent-Length: 2\r\n\r\n{}");
                        TestUtils.assertContains(respB, "HTTP/1.1 400");
                        TestUtils.assertContains(respB, "version='v2'");

                        final String respA = readHttpResponse(socketA.getInputStream(), firstByteA);
                        TestUtils.assertContains(respA, "HTTP/1.1 400");
                        TestUtils.assertContains(respA, "version='v1'");
                    }

                    // Case 2: parked HTTP 413 (size=54) interleaved with another HTTP 413 (size=60)
                    try (
                            Socket socketA = new Socket("localhost", HTTP_PORT);
                            Socket socketB = new Socket("localhost", HTTP_PORT)
                    ) {
                        socketA.setSoTimeout(30_000);
                        socketB.setSoTimeout(30_000);
                        final OutputStream outA = socketA.getOutputStream();

                        outA.write(("PUT /settings?version=0 HTTP/1.1\r\nHost: localhost:" + HTTP_PORT + "\r\nContent-Length: " + over54.length() + "\r\n\r\n" + over54)
                                .getBytes(StandardCharsets.US_ASCII));
                        outA.flush();
                        final int firstByteA = socketA.getInputStream().read();
                        Assert.assertEquals('H', firstByteA);

                        final String respB = sendRawRequest(socketB, "PUT /settings?version=0 HTTP/1.1\r\nHost: localhost:" + HTTP_PORT + "\r\nContent-Length: " + over60.length() + "\r\n\r\n" + over60);
                        TestUtils.assertContains(respB, "HTTP/1.1 413");
                        TestUtils.assertContains(respB, "[size=60, maxSize=53]");

                        final String respA = readHttpResponse(socketA.getInputStream(), firstByteA);
                        TestUtils.assertContains(respA, "HTTP/1.1 413");
                        TestUtils.assertContains(respA, "[size=54, maxSize=53]");
                    }

                    // Case 3: parked HTTP 200 interleaved with an in-flight partial PUT (statusCode == -1)
                    try (
                            Socket socketA = new Socket("localhost", HTTP_PORT);
                            Socket socketB = new Socket("localhost", HTTP_PORT)
                    ) {
                        socketA.setSoTimeout(30_000);
                        socketB.setSoTimeout(30_000);
                        final OutputStream outA = socketA.getOutputStream();
                        final OutputStream outB = socketB.getOutputStream();

                        // Socket B starts a partial PUT whose state has statusCode == -1 and a partial body
                        final String partialBodyB = "{\"secret\":\"from_b";
                        outB.write(("PUT /settings?version=0 HTTP/1.1\r\nHost: localhost:" + HTTP_PORT + "\r\nContent-Length: 40\r\n\r\n" + partialBodyB)
                                .getBytes(StandardCharsets.US_ASCII));
                        outB.flush();

                        final String okBody = "{\"k\":\"v" + i + "\"}";
                        outA.write(("PUT /settings?version=" + i + " HTTP/1.1\r\nHost: localhost:" + HTTP_PORT + "\r\nContent-Length: " + okBody.length() + "\r\n\r\n" + okBody)
                                .getBytes(StandardCharsets.US_ASCII));
                        outA.flush();
                        final int firstByteA = socketA.getInputStream().read();
                        Assert.assertEquals('H', firstByteA);

                        // Send one more byte on Socket B so the worker runs resumeRecv(B) while A is parked
                        outB.write('X');
                        outB.flush();

                        final String respA = readHttpResponse(socketA.getInputStream(), firstByteA);
                        TestUtils.assertContains(respA, "HTTP/1.1 200 OK");
                        TestUtils.assertContains(respA, "{\"status\":\"OK\"}");
                    }
                }
            }
        });
    }

    @Test
    public void testPreferencesUpdateListener() throws Exception {
        final PreferencesUpdateListener listener = new PreferencesUpdateListener() {
            private boolean firstCall = true;

            @Override
            public void update(PreferencesMap preferencesMap) {
                // the first call originates from registerListener(),
                // and at that time the map is empty
                assertEquals(firstCall ? null : "instance1", preferencesMap.get("instance_name"));
                assertEquals(firstCall ? null : "desc1", preferencesMap.get("instance_desc"));
                firstCall = false;
            }
        };

        assertMemoryLeak(() -> {
            try (final ServerMain serverMain = ServerMain.create(root)) {
                serverMain.start();

                final SettingsStore settingsStore = serverMain.getEngine().getSettingsStore();
                settingsStore.registerListener(listener);
                try (HttpClient httpClient = HttpClientFactory.newPlainTextInstance(new DefaultHttpClientConfiguration())) {
                    savePreferences(httpClient, "{\"instance_name\":\"instance1\",\"instance_desc\":\"desc1\"}", OVERWRITE, 0L);
                }
            }
        });
    }

    @Test
    public void testReadOnlyHttp() throws Exception {
        assertMemoryLeak(() -> {
            try (final TestServerMain serverMain = startWithEnvVariables(
                    PropertyKey.HTTP_SECURITY_READONLY.getEnvVarName(), "true")
            ) {
                serverMain.start();

                String expected = "{" +
                        "\"config\":{" +
                        "\"release.type\":\"OSS\"," +
                        "\"release.version\":\"[DEVELOPMENT]\"," +
                        "\"http.settings.readonly\":false," +
                        "\"accepting.writes\":[\"tcp\", \"pgwire\"]," +
                        "\"line.proto.support.versions\":[1,2,3]," +
                        "\"ilp.proto.transports\":[\"tcp\", \"http\"]," +
                        "\"posthog.enabled\":false," +
                        "\"posthog.api.key\":null," +
                        "\"cairo.max.file.name.length\":127" +
                        "}," +
                        "\"preferences.version\":0," +
                        "\"preferences\":{" +
                        "}" +
                        "}";
                try (HttpClient httpClient = HttpClientFactory.newPlainTextInstance(new DefaultHttpClientConfiguration())) {
                    assertSettingsRequest(httpClient, expected);
                }
            }

            try (final TestServerMain serverMain = startWithEnvVariables(
                    PropertyKey.READ_ONLY_INSTANCE.getEnvVarName(), "true")
            ) {
                serverMain.start();

                String expected = "{" +
                        "\"config\":{" +
                        "\"release.type\":\"OSS\"," +
                        "\"release.version\":\"[DEVELOPMENT]\"," +
                        "\"http.settings.readonly\":false," +
                        "\"accepting.writes\":[]," +
                        "\"line.proto.support.versions\":[1,2,3]," +
                        "\"ilp.proto.transports\":[\"tcp\", \"http\"]," +
                        "\"posthog.enabled\":false," +
                        "\"posthog.api.key\":null," +
                        "\"cairo.max.file.name.length\":127" +
                        "}," +
                        "\"preferences.version\":0," +
                        "\"preferences\":{" +
                        "}" +
                        "}";
                try (HttpClient httpClient = HttpClientFactory.newPlainTextInstance(new DefaultHttpClientConfiguration())) {
                    assertSettingsRequest(httpClient, expected);
                }
            }
        });
    }

    @Test
    public void testSettingsOSS() throws Exception {
        assertMemoryLeak(() -> {
            try (final ServerMain serverMain = new ServerMain(getServerMainArgs())) {
                serverMain.start();

                try (HttpClient httpClient = HttpClientFactory.newPlainTextInstance(new DefaultHttpClientConfiguration())) {
                    assertSettingsRequest(httpClient, OSS_PAYLOAD);
                }
            }
        });
    }

    @Test
    public void testSettingsReadOnly() throws Exception {
        assertMemoryLeak(() -> {
            try (final ServerMain serverMain = ServerMain.create(root, new HashMap<>() {{
                put(PropertyKey.HTTP_SETTINGS_READONLY.getEnvVarName(), "true");
            }})) {
                serverMain.start();

                final SettingsStore settingsStore = serverMain.getEngine().getSettingsStore();
                try (HttpClient httpClient = HttpClientFactory.newPlainTextInstance(new DefaultHttpClientConfiguration())) {
                    assertPreferencesRequest(httpClient, "{\"instance_name\":\"instance1\",\"instance_desc\":\"desc\"}", OVERWRITE, 0L,
                            HTTP_UNAUTHORIZED, "{\"error\":\"The /settings endpoint is read-only\"}\r\n");

                    assertPreferencesStore(settingsStore, 0, "\"preferences\":{}");

                    assertSettingsRequest(httpClient, "{" +
                            "\"config\":{" +
                            "\"release.type\":\"OSS\"," +
                            "\"release.version\":\"[DEVELOPMENT]\"," +
                            "\"http.settings.readonly\":true," +
                            "\"accepting.writes\":[\"http\", \"tcp\", \"pgwire\"]," +
                            "\"line.proto.support.versions\":[1,2,3]," +
                            "\"ilp.proto.transports\":[\"tcp\", \"http\"]," +
                            "\"posthog.enabled\":false," +
                            "\"posthog.api.key\":null," +
                            "\"cairo.max.file.name.length\":127" +
                            "}," +
                            "\"preferences.version\":0," +
                            "\"preferences\":{" +
                            "}" +
                            "}");
                }
            }
        });
    }

    @Test
    public void testSettingsReadOnlyForAuthenticatedUser() throws Exception {
        // The settings-read-only restriction must survive the per-principal derivation. With http.user
        // configured, ReadOnlyUsersAwareSecurityContextFactory no longer hands out the SETTINGS_READ_ONLY
        // singleton: it derives a context from it via forPrincipal(), and newPrincipalContext() has to carry
        // the settingsReadOnly flag across. If it did not, an authenticated user would silently regain WRITE
        // access to /settings on an instance configured read-only.
        //
        // testSettingsReadOnly above cannot catch that: it is anonymous, so forPrincipal() short-circuits back
        // to the untouched singleton and the derived path is never taken.
        assertMemoryLeak(() -> {
            try (final ServerMain serverMain = ServerMain.create(root, new HashMap<>() {{
                put(PropertyKey.HTTP_SETTINGS_READONLY.getEnvVarName(), "true");
                put(PropertyKey.HTTP_USER.getEnvVarName(), "foo");
                put(PropertyKey.HTTP_PASSWORD.getEnvVarName(), "bar");
            }})) {
                serverMain.start();

                final SettingsStore settingsStore = serverMain.getEngine().getSettingsStore();
                try (HttpClient httpClient = HttpClientFactory.newPlainTextInstance(new DefaultHttpClientConfiguration())) {
                    // the request authenticates, then the derived context's settings-read-only restriction denies it
                    assertPreferencesRequest(httpClient, "{\"instance_name\":\"instance1\",\"instance_desc\":\"desc\"}", OVERWRITE, 0L,
                            "foo", "bar", HTTP_UNAUTHORIZED, "{\"error\":\"The /settings endpoint is read-only\"}\r\n");

                    // and nothing reached the store
                    assertPreferencesStore(settingsStore, 0, "\"preferences\":{}");
                }
            }
        });
    }

    @Test
    public void testSettingsWithDefaultProps() throws Exception {
        final Bootstrap bootstrap = new Bootstrap(
                new PropBootstrapConfiguration() {
                    @Override
                    public ServerConfiguration getServerConfiguration(Bootstrap bootstrap) throws Exception {
                        return new PropServerConfiguration(
                                bootstrap.getRootDirectory(),
                                bootstrap.loadProperties(),
                                getEnv(),
                                bootstrap.getLog(),
                                bootstrap.getBuildInformation(),
                                new FilesFacadeImpl(),
                                bootstrap.getMicrosecondClock(),
                                (configuration, engine, freeOnExit) -> new FactoryProviderImpl(configuration)
                        ) {
                            @Override
                            public CairoConfiguration getCairoConfiguration() {
                                return new DefaultCairoConfiguration(bootstrap.getRootDirectory());
                            }

                            @Override
                            public PublicPassthroughConfiguration getPublicPassthroughConfiguration() {
                                return new DefaultPublicPassthroughConfiguration();
                            }
                        };
                    }
                },
                getServerMainArgs()
        );

        assertMemoryLeak(() -> {
            try (final ServerMain serverMain = new ServerMain(bootstrap)) {
                serverMain.start();

                try (HttpClient httpClient = HttpClientFactory.newPlainTextInstance(new DefaultHttpClientConfiguration())) {
                    assertSettingsRequest(httpClient, DEFAULT_PAYLOAD);
                }
            }
        });
    }

    @Test
    public void testSettingsWithProps() throws Exception {
        final Bootstrap bootstrap = new Bootstrap(
                new PropBootstrapConfiguration() {
                    @Override
                    public ServerConfiguration getServerConfiguration(Bootstrap bootstrap) throws Exception {
                        return new PropServerConfiguration(
                                bootstrap.getRootDirectory(),
                                bootstrap.loadProperties(),
                                getEnv(),
                                bootstrap.getLog(),
                                bootstrap.getBuildInformation(),
                                new FilesFacadeImpl(),
                                bootstrap.getMicrosecondClock(),
                                (configuration, engine, freeOnExit) -> new FactoryProviderImpl(configuration)
                        ) {
                            @Override
                            public CairoConfiguration getCairoConfiguration() {
                                return new DefaultCairoConfiguration(bootstrap.getRootDirectory()) {
                                    @Override
                                    public boolean exportConfiguration(CharSink<?> sink) {
                                        final CairoConfiguration config = getCairoConfiguration();
                                        str(PropertyKey.CAIRO_LEGACY_SNAPSHOT_INSTANCE_ID.getPropertyPath(), config.getDbDirectory(), sink);
                                        integer(PropertyKey.CAIRO_MAX_FILE_NAME_LENGTH.getPropertyPath(), config.getMaxFileNameLength(), sink);
                                        bool(PropertyKey.CAIRO_WAL_SUPPORTED.getPropertyPath(), config.isWalSupported(), sink);
                                        return true;
                                    }
                                };
                            }

                            @Override
                            public PublicPassthroughConfiguration getPublicPassthroughConfiguration() {
                                return new DefaultPublicPassthroughConfiguration() {
                                    @Override
                                    public boolean exportConfiguration(CharSink<?> sink) {
                                        final PublicPassthroughConfiguration config = getPublicPassthroughConfiguration();
                                        bool(PropertyKey.POSTHOG_ENABLED.getPropertyPath(), config.isPosthogEnabled(), sink);
                                        str(PropertyKey.POSTHOG_API_KEY.getPropertyPath(), config.getPosthogApiKey(), sink);
                                        return true;
                                    }
                                };
                            }
                        };
                    }
                },
                getServerMainArgs()
        );

        assertMemoryLeak(() -> {
            try (final ServerMain serverMain = new ServerMain(bootstrap)) {
                serverMain.start();

                try (HttpClient httpClient = HttpClientFactory.newPlainTextInstance(new DefaultHttpClientConfiguration())) {
                    assertSettingsRequest(httpClient, TEST_PAYLOAD);
                }
            }
        });
    }

    private void assertPreferencesStore(SettingsStore settingsStore, int expectedVersion, String expectedPreferences) {
        Assert.assertEquals(expectedVersion, settingsStore.getVersion());
        sink.clear();
        settingsStore.exportPreferences(sink);
        assertEquals(expectedPreferences, sink);
    }

    private void testInvalidPreferencesVersion(HttpClient httpClient, SettingsStore settingsStore, String version) {
        final HttpClient.Request request = httpClient.newRequest("localhost", HTTP_PORT).POST();
        request.url("/settings?version=" + version).withContent().put("{\"key1\":\"value111\",\"instance_desc\":\"desc222\"}");
        ClientHttpUtils.assertResponse(request, HTTP_BAD_REQUEST, "{\"error\":\"Invalid version, numeric value expected [version='" + version + "']\"}\r\n");

        assertPreferencesStore(settingsStore, 0, "\"preferences\":{}");

        assertSettingsRequest(httpClient, "{" +
                "\"config\":{" +
                "\"release.type\":\"OSS\"," +
                "\"release.version\":\"[DEVELOPMENT]\"," +
                "\"http.settings.readonly\":false," +
                "\"accepting.writes\":[\"http\", \"tcp\", \"pgwire\"]," +
                "\"line.proto.support.versions\":[1,2,3]," +
                "\"ilp.proto.transports\":[\"tcp\", \"http\"]," +
                "\"posthog.enabled\":false," +
                "\"posthog.api.key\":null," +
                "\"cairo.max.file.name.length\":127}," +
                "\"preferences.version\":0," +
                "\"preferences\":{}" +
                "}");
    }

    private static class SavingSettingsStore extends SettingsStore {
        private SavingSettingsStore(CairoConfiguration configuration) {
            super(configuration);
        }

        @Override
        public synchronized void exportPreferences(Utf8StringSink settings) {
            super.exportPreferences(settings);
            save();
        }

        @Override
        public synchronized long getVersion() {
            final long version = super.getVersion();
            save();
            return version;
        }

        private void save() {
            final long version = super.getVersion();
            try (DirectUtf8Sink preferences = new DirectUtf8Sink(32)) {
                preferences.put("{\"v\":\"").put(version + 1).put("\"}");
                save(preferences, OVERWRITE, version);
            }
        }
    }
}
