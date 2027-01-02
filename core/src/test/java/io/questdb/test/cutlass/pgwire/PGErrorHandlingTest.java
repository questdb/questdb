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

package io.questdb.test.cutlass.pgwire;

import io.questdb.Bootstrap;
import io.questdb.FactoryProviderImpl;
import io.questdb.PropBootstrapConfiguration;
import io.questdb.PropServerConfiguration;
import io.questdb.ServerConfiguration;
import io.questdb.ServerMain;
import io.questdb.cutlass.auth.SocketAuthenticator;
import io.questdb.cutlass.pgwire.PGAuthenticatorFactory;
import io.questdb.network.Socket;
import io.questdb.std.Files;
import io.questdb.std.FilesFacadeImpl;
import io.questdb.std.Misc;
import io.questdb.std.str.LPSZ;
import io.questdb.std.str.Utf8s;
import io.questdb.test.AbstractBootstrapTest;
import io.questdb.test.tools.LogCapture;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.NotNull;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;
import org.postgresql.util.PSQLException;

import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.util.Properties;
import java.util.concurrent.atomic.AtomicInteger;

import static io.questdb.ParanoiaState.LOG_PARANOIA_MODE;
import static io.questdb.ParanoiaState.LOG_PARANOIA_MODE_NONE;

public class PGErrorHandlingTest extends AbstractBootstrapTest {

    @Before
    public void setUp() {
        super.setUp();
        TestUtils.unchecked(() -> createDummyConfiguration());
        dbPath.parent().$();
    }

    @Test
    public void testStartupInvalidUtf8PropertyLogsSafely() throws Exception {
        Assert.assertNotEquals(LOG_PARANOIA_MODE_NONE, LOG_PARANOIA_MODE);
        TestUtils.assertMemoryLeak(() -> {
            final LogCapture capture = new LogCapture();
            try {
                capture.start();
                try (ServerMain serverMain = startWithEnvVariables()) {
                    serverMain.start();

                    final ByteArrayOutputStream body = new ByteArrayOutputStream();
                    body.write("user".getBytes(StandardCharsets.US_ASCII));
                    body.write(0);
                    body.write("admin".getBytes(StandardCharsets.US_ASCII));
                    body.write(0);
                    body.write("options".getBytes(StandardCharsets.US_ASCII));
                    body.write(0);
                    body.write(new byte[]{'b', 'a', 'd', (byte) 0xE9, 'v', 'a', 'l', (byte) 0xC3});
                    body.write(0);
                    body.write(0);
                    final byte[] payload = body.toByteArray();

                    try (java.net.Socket sock = new java.net.Socket("127.0.0.1", PG_PORT)) {
                        sock.setSoTimeout(5_000);
                        final DataOutputStream out = new DataOutputStream(sock.getOutputStream());
                        out.writeInt(8 + payload.length);
                        out.writeInt(196608); // PG protocol v3.0
                        out.write(payload);
                        out.flush();

                        // Server must complete startup message handling without LogError and request cleartext password.
                        final DataInputStream in = new DataInputStream(sock.getInputStream());
                        Assert.assertEquals('R', in.readByte());
                        Assert.assertEquals(8, in.readInt());
                        Assert.assertEquals(3, in.readInt()); // AuthenticationCleartextPassword
                    }
                    capture.waitFor("invalid property [name=options, value=bad\\xE9val\\xC3]");
                }
            } finally {
                capture.stop();
            }
        });
    }

    @Test
    public void testUnexpectedErrorDuringSQLExecutionHandled() throws Exception {
        final AtomicInteger counter = new AtomicInteger(0);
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
                                new FilesFacadeImpl() {
                                    @Override
                                    public long openRW(LPSZ name, int opts) {
                                        if (Utf8s.endsWithAscii(name, "x" + Files.SEPARATOR + "_meta")) {
                                            throw new RuntimeException("Test error");
                                        }
                                        return super.openRW(name, opts);
                                    }
                                },
                                bootstrap.getMicrosecondClock(),
                                (configuration, engine, freeOnExit) -> new FactoryProviderImpl(configuration)
                        );
                    }
                },
                getServerMainArgs()
        );

        TestUtils.assertMemoryLeak(() -> {
            try (ServerMain serverMain = new ServerMain(bootstrap)) {
                serverMain.start();

                try (Connection conn = getConnection()) {
                    conn.createStatement().execute("create table x as (select 1L y)");
                    Assert.fail("Expected exception is missing");
                } catch (PSQLException e) {
                    TestUtils.assertContains(e.getMessage(), "ERROR: Test error");
                }
            }
        });
    }

    @Test
    public void testUnexpectedErrorOutsideSQLExecutionResultsInDisconnect() throws Exception {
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
                                FilesFacadeImpl.INSTANCE,
                                bootstrap.getMicrosecondClock(),
                                (configuration, engine, freeOnExit) -> new FactoryProviderImpl(configuration) {
                                    @Override
                                    public @NotNull PGAuthenticatorFactory getPgWireAuthenticatorFactory() {
                                        return (pgWireConfiguration, circuitBreaker, registry, optionsListener) -> new SocketAuthenticator() {

                                            @Override
                                            public void close() {
                                                Misc.free(circuitBreaker);
                                            }

                                            @Override
                                            public CharSequence getPrincipal() {
                                                return null;
                                            }

                                            @Override
                                            public long getRecvBufPos() {
                                                return 0;
                                            }

                                            @Override
                                            public long getRecvBufPseudoStart() {
                                                return 0;
                                            }

                                            @Override
                                            public int handleIO() {
                                                return 0;
                                            }

                                            @Override
                                            public void init(@NotNull Socket socket, long recvBuffer, long recvBufferLimit, long sendBuffer, long sendBufferLimit) {
                                            }

                                            @Override
                                            public boolean isAuthenticated() {
                                                throw new RuntimeException("Test error");
                                            }
                                        };
                                    }
                                }
                        );
                    }
                },
                getServerMainArgs()
        );

        TestUtils.assertMemoryLeak(() -> {
            try (ServerMain serverMain = new ServerMain(bootstrap)) {
                serverMain.start();
                try (Connection ignored = getConnection()) {
                    Assert.fail("Expected exception is missing");
                } catch (PSQLException e) {
                    TestUtils.assertContains(e.getMessage(), "The connection attempt failed.");
                }
            }
        });
    }

    private static Connection getConnection() throws SQLException {
        Properties properties = new Properties();
        properties.setProperty("user", "admin");
        properties.setProperty("password", "quest");
        final String url = String.format("jdbc:postgresql://127.0.0.1:%d/qdb", PG_PORT);
        return DriverManager.getConnection(url, properties);
    }
}
