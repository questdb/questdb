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
import io.questdb.cutlass.http.DefaultHttpServerConfiguration;
import io.questdb.cutlass.http.MimeTypesCache;
import io.questdb.cutlass.http.processors.StaticContentProcessorConfiguration;
import io.questdb.std.Files;
import io.questdb.std.FilesFacade;
import io.questdb.std.Utf8SequenceObjHashMap;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.Path;
import io.questdb.std.str.Utf8Sequence;
import io.questdb.std.str.Utf8String;
import io.questdb.std.str.Utf8s;
import io.questdb.test.AbstractTest;
import io.questdb.test.std.TestFilesFacadeImpl;
import org.junit.Assert;
import org.junit.Test;

import java.nio.charset.StandardCharsets;
import java.nio.file.Paths;
import java.util.concurrent.atomic.AtomicInteger;

import static io.questdb.test.cutlass.http.SendAndReceiveRequestBuilder.RequestHeaders;

public class StaticContentHeaderTest extends AbstractTest {
    private static final String BAD_REQUEST_RESPONSE = """
            HTTP/1.1 400 Bad request\r
            Server: questDB/1.0\r
            Date: Thu, 1 Jan 1970 00:00:00 GMT\r
            Transfer-Encoding: chunked\r
            Content-Type: text/plain; charset=utf-8\r
            \r
            0d\r
            Bad request\r
            \r
            00\r
            \r
            """;

    @Test
    public void testAttachmentFileNameEscapesQuotesAndRejectsControlChars() throws Exception {
        final byte[] payload = "hello world".getBytes(StandardCharsets.UTF_8);
        final java.nio.file.Path backingFile = Paths.get(root, "payload.bin");
        java.nio.file.Files.write(backingFile, payload);
        final AtomicInteger openCount = new AtomicInteger();
        final FilesFacade virtualFiles = new TestFilesFacadeImpl() {
            @Override
            public boolean exists(LPSZ path) {
                return isVirtual(path) || super.exists(path);
            }

            @Override
            public long getLastModified(LPSZ path) {
                return isVirtual(path) ? 123456L : super.getLastModified(path);
            }

            @Override
            public long length(LPSZ name) {
                return isVirtual(name) ? payload.length : super.length(name);
            }

            @Override
            public long openRO(LPSZ name) {
                if (isVirtual(name)) {
                    openCount.incrementAndGet();
                    try (Path realPath = new Path().of(backingFile.toString())) {
                        return super.openRO(realPath.$());
                    }
                }
                return super.openRO(name);
            }

            private boolean isVirtual(LPSZ path) {
                return Utf8s.endsWithAscii(path, ".txt");
            }
        };

        testerWithStaticConfig(virtualFiles, new Utf8SequenceObjHashMap<>()).run((_, _) -> new SendAndReceiveRequestBuilder().executeMany(executor -> {
            // Control characters in an attachment filename must be rejected before opening the file.
            for (int c : new int[]{0x00, 0x01, 0x09, 0x1F, 0x7F}) {
                final String ctlName = "bad" + (char) c + ".txt";
                executor.execute(
                        "GET /" + ctlName + "?attachment=true HTTP/1.1\r\n" + RequestHeaders,
                        BAD_REQUEST_RESPONSE
                );
                executor.execute(
                        "GET /" + ctlName + "?attachment=true HTTP/1.1\r\nRange: bytes=0-4\r\n" + RequestHeaders,
                        BAD_REQUEST_RESPONSE
                );
            }
            Assert.assertEquals("rejected attachment requests must not open files", 0, openCount.get());

            // Non-attachment requests omit Content-Disposition and serve the file directly.
            executor.execute(
                    "GET /plain.txt HTTP/1.1\r\n" + RequestHeaders,
                    """
                            HTTP/1.1 200 OK\r
                            Server: questDB/1.0\r
                            Date: Thu, 1 Jan 1970 00:00:00 GMT\r
                            Content-Length: 11\r
                            Content-Type: text/plain\r
                            ETag: "123456"\r
                            \r
                            hello world"""
            );

            // Quotes and (on POSIX, where '\' is not a path separator) backslashes are RFC 9110 escaped.
            final String rawName = Files.SEPARATOR == '/' ? "a\"b\\c.txt" : "a\"b.txt";
            final String escapedName = Files.SEPARATOR == '/' ? "a\\\"b\\\\c.txt" : "a\\\"b.txt";

            executor.execute(
                    "GET /" + rawName + "?attachment=true HTTP/1.1\r\n" + RequestHeaders,
                    """
                            HTTP/1.1 200 OK\r
                            Server: questDB/1.0\r
                            Date: Thu, 1 Jan 1970 00:00:00 GMT\r
                            Content-Length: 11\r
                            Content-Type: text/plain\r
                            Content-Disposition: attachment; filename="%s"\r
                            ETag: "123456"\r
                            \r
                            hello world""".formatted(escapedName)
            );
            executor.execute(
                    "GET /" + rawName + "?attachment=true HTTP/1.1\r\nRange: bytes=0-4\r\n" + RequestHeaders,
                    """
                            HTTP/1.1 206 Partial content\r
                            Server: questDB/1.0\r
                            Date: Thu, 1 Jan 1970 00:00:00 GMT\r
                            Content-Length: 5\r
                            Content-Type: text/plain\r
                            Content-Disposition: attachment; filename="%s"\r
                            Accept-Ranges: bytes\r
                            Content-Range: bytes 0-4/11\r
                            ETag: "123456"\r
                            \r
                            hello""".formatted(escapedName)
            );
        }));
    }

    @Test
    public void testRedirectQueryControlCharacterIsRejected() throws Exception {
        final Utf8SequenceObjHashMap<Utf8Sequence> redirects = new Utf8SequenceObjHashMap<>();
        redirects.put(new Utf8String("/"), new Utf8String("/index.html"));

        testerWithStaticConfig(TestFilesFacadeImpl.INSTANCE, redirects).run((_, _) -> new SendAndReceiveRequestBuilder().executeMany(executor -> {
            // Every non-CRLF RFC 5234 CTL in the raw query string must be rejected rather than echoed into Location.
            for (int c = 0; c < 0x80; c = c == 0x1F ? 0x7F : c + 1) {
                if (c == '\r' || c == '\n') {
                    continue;
                }
                executor.execute(
                        "GET /?k=a" + (char) c + "b HTTP/1.1\r\n" + RequestHeaders,
                        BAD_REQUEST_RESPONSE
                );
            }

            // Normal redirects with and without query strings continue to work on the same connection.
            executor.execute(
                    "GET /?a=1&b=2 HTTP/1.1\r\n" + RequestHeaders,
                    """
                            HTTP/1.1 301 Moved Permanently\r
                            Server: questDB/1.0\r
                            Date: Thu, 1 Jan 1970 00:00:00 GMT\r
                            Content-Length: 0\r
                            Location: /index.html?a=1&b=2\r
                            \r
                            """
            );
            executor.execute(
                    "GET / HTTP/1.1\r\n" + RequestHeaders,
                    """
                            HTTP/1.1 301 Moved Permanently\r
                            Server: questDB/1.0\r
                            Date: Thu, 1 Jan 1970 00:00:00 GMT\r
                            Content-Length: 0\r
                            Location: /index.html\r
                            \r
                            """
            );
        }));
    }

    private static HttpQueryTestBuilder testerWithStaticConfig(
            FilesFacade ff,
            Utf8SequenceObjHashMap<Utf8Sequence> redirects
    ) {
        final HttpServerConfigurationBuilder configBuilder = new HttpServerConfigurationBuilder() {
            @Override
            public DefaultHttpServerConfiguration build(CairoConfiguration cairoConfiguration) {
                final DefaultHttpServerConfiguration base = super.build(cairoConfiguration);
                final StaticContentProcessorConfiguration baseStatic = base.getStaticContentProcessorConfiguration();
                final StaticContentProcessorConfiguration wrappedStatic = new StaticContentProcessorConfiguration() {
                    @Override
                    public FilesFacade getFilesFacade() {
                        return ff;
                    }

                    @Override
                    public String getKeepAliveHeader() {
                        return baseStatic.getKeepAliveHeader();
                    }

                    @Override
                    public MimeTypesCache getMimeTypesCache() {
                        return baseStatic.getMimeTypesCache();
                    }

                    @Override
                    public CharSequence getPublicDirectory() {
                        return baseStatic.getPublicDirectory();
                    }

                    @Override
                    public Utf8SequenceObjHashMap<Utf8Sequence> getRedirectMap() {
                        return redirects;
                    }

                    @Override
                    public byte getRequiredAuthType() {
                        return baseStatic.getRequiredAuthType();
                    }
                };
                return new DefaultHttpServerConfiguration(cairoConfiguration, base.getHttpContextConfiguration()) {
                    @Override
                    public int getBindPort() {
                        return base.getBindPort();
                    }

                    @Override
                    public int getSendBufferSize() {
                        return base.getSendBufferSize();
                    }

                    @Override
                    public StaticContentProcessorConfiguration getStaticContentProcessorConfiguration() {
                        return wrappedStatic;
                    }

                    @Override
                    public int getWorkerCount() {
                        return base.getWorkerCount();
                    }
                };
            }
        };
        return new HttpQueryTestBuilder()
                .withTempFolder(root)
                .withWorkerCount(1)
                .withHttpServerConfigBuilder(configBuilder)
                .withTelemetry(false);
    }
}
