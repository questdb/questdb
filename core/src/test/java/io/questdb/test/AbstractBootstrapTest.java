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

package io.questdb.test;

import io.questdb.Bootstrap;
import io.questdb.DynamicPropServerConfiguration;
import io.questdb.FactoryProviderFactoryImpl;
import io.questdb.PropBootstrapConfiguration;
import io.questdb.PropServerConfiguration;
import io.questdb.PropertyKey;
import io.questdb.ServerConfiguration;
import io.questdb.test.cairo.Overrides;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.TableToken;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.std.Files;
import io.questdb.std.FilesFacade;
import io.questdb.std.Misc;
import io.questdb.std.Os;
import io.questdb.std.str.Path;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;
import org.junit.AfterClass;
import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.Rule;
import org.junit.rules.Timeout;
import org.postgresql.util.PSQLException;

import java.io.PrintWriter;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.util.HashMap;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;

import static io.questdb.PropertyKey.*;

public abstract class AbstractBootstrapTest extends AbstractTest {
    protected static final String CHARSET = "UTF8";
    protected static final int ILP_BUFFER_SIZE = 4 * 1024;
    protected static final Properties PG_CONNECTION_PROPERTIES = new Properties();
    protected static int ILP_WORKER_COUNT = 1;
    protected static Path auxPath;
    protected static Path dbPath;
    protected static int dbPathLen;
    protected static int randomPortOffset = (int) (Os.currentTimeMicros() % 100);
    protected static final int HTTP_MIN_PORT = 9011 + randomPortOffset;
    protected static final int HTTP_PORT = 9010 + randomPortOffset;
    protected static final int ILP_PORT = 9009 + randomPortOffset;
    protected static final int PG_PORT = 8822 + randomPortOffset;
    protected static final String PG_CONNECTION_URI = getPgConnectionUri(PG_PORT);
    @Rule
    public Timeout timeout = Timeout.builder()
            .withTimeout(20 * 60 * 1000, TimeUnit.MILLISECONDS)
            .withLookingForStuckThread(true)
            .build();

    @BeforeClass
    public static void setUpStatic() throws Exception {
        AbstractTest.setUpStatic();
        TestUtils.unchecked(() -> {
            dbPath = new Path().of(root).concat(PropServerConfiguration.DB_DIRECTORY);
            dbPathLen = dbPath.size();
            auxPath = new Path();
            dbPath.trimTo(dbPathLen).$();
        });
    }

    public static TestServerMain startWithEnvVariables(String... envs) {
        return startWithEnvVariables(root, envs);
    }

    /**
     * As {@link #startWithEnvVariables(String...)}, on the given files facade.
     */
    public static TestServerMain startWithEnvVariables(FilesFacade ff, String... envs) {
        return startWithEnvVariables(root, ff, TestServerMain::new, envs);
    }

    public static TestServerMain startWithEnvVariables(CharSequence root, String... envs) {
        return startWithEnvVariables(root, null, TestServerMain::new, envs);
    }

    /**
     * As {@link #startWithEnvVariables(CharSequence, String...)}, with {@code factory} building the
     * server from its bootstrap, so a test can start a {@link TestServerMain} subclass.
     */
    public static TestServerMain startWithEnvVariables(
            CharSequence root,
            Function<Bootstrap, TestServerMain> factory,
            String... envs
    ) {
        return startWithEnvVariables(root, null, factory, envs);
    }

    private static TestServerMain startWithEnvVariables(
            CharSequence root,
            @Nullable FilesFacade ff,
            Function<Bootstrap, TestServerMain> factory,
            String... envs
    ) {
        assert envs.length % 2 == 0;

        Map<String, String> envMap = new HashMap<>();
        for (int i = 0; i < envs.length; i += 2) {
            // PropServerConfiguration ignores QuestDB property paths in the environment map.
            // Callers must pass recognized QuestDB settings via PropertyKey.getEnvVarName().
            assert PropertyKey.getByString(envs[i]).isEmpty()
                    : "QuestDB property path passed as env var; use PropertyKey.getEnvVarName(): " + envs[i];
            envMap.put(envs[i], envs[i + 1]);
        }
        TestServerMain serverMain = factory.apply(newBootstrapWithEnvVariables(root, envMap, ff));
        try {
            serverMain.start();
            return serverMain;
        } catch (Throwable th) {
            Misc.free(serverMain, th);
            throw th;
        }
    }

    @AfterClass
    public static void tearDownStatic() {
        dbPath = Misc.free(dbPath);
        auxPath = Misc.free(auxPath);
        AbstractTest.tearDownStatic();
    }

    protected static void assertMemoryLeak(TestUtils.LeakProneCode code) throws Exception {
        // Snapshotted before the leak check baselines so the failure dump below can flag
        // thread-local Path births that happened inside the measurement window.
        final long tlPathBirthBaseline = Path.getThreadLocalBirthCount();
        try {
            TestUtils.assertMemoryLeak(() -> {
                code.run();
                CLOSEABLE.forEach(Misc::free);
            });
        } catch (AssertionError e) {
            // A leaked native thread-local (e.g. a Path slot held by a straggler thread that
            // outlived the leak-check baseline) is invisible in the failure message. Append the
            // live thread names so a CI-only sighting identifies the straggler without a repro.
            StringBuilder sb = new StringBuilder(e.getMessage() == null ? "" : e.getMessage());
            sb.append(" [live threads at failure:");
            Thread.getAllStackTraces().keySet().stream()
                    .map(Thread::getName)
                    .sorted()
                    .forEach(name -> sb.append(' ').append(name).append(';'));
            sb.append(']');
            // A still-open thread-local Path whose birth thread is NOT in the live-thread list
            // above is the leaker: its thread died without running a Path cleaner. The registry
            // is populated only under -Dquestdb.path.tl.attribution=true (set in the surefire
            // argLine), so a healthy run pays a registry add/remove and prints nothing.
            if (sb.indexOf("NATIVE_PATH_THREAD_LOCAL") >= 0) {
                sb.append(" [live thread-local Paths:")
                        .append(Path.dumpLiveThreadLocalAttributions(tlPathBirthBaseline))
                        .append(']');
            }
            AssertionError annotated = new AssertionError(sb.toString());
            annotated.setStackTrace(e.getStackTrace());
            throw annotated;
        }
    }

    protected static void assertQueryFails(
            String username,
            String password,
            int port,
            String queryText,
            String exceptionMessageMustContain,
            String assertionFailureMessage
    ) throws SQLException {
        try (Connection conn = getConnection(username, password, port)) {
            conn.createStatement().execute(queryText);
            Assert.fail(assertionFailureMessage);
        } catch (PSQLException e) {
            TestUtils.assertContains(e.getMessage(), exceptionMessageMustContain);
        }
    }

    protected static void assertQuerySucceeds(
            String username,
            String password,
            int port,
            String queryText,
            String assertionFailureMessage
    ) throws SQLException {
        try (Connection conn = getConnection(username, password, port)) {
            conn.createStatement().execute(queryText);
        } catch (PSQLException e) {
            throw new AssertionError(assertionFailureMessage, e);
        }
    }

    protected static void createDummyConfiguration(String... extra) throws Exception {
        createDummyConfigurationInRoot(root, extra);
    }

    protected static void createDummyConfiguration(
            int httpPort,
            int httpMinPort,
            int pgPort,
            int ilpPort,
            String root,
            String... extra
    ) throws Exception {
        createDummyConfigurationWithTelemetryEnable(httpPort, httpMinPort, pgPort, ilpPort, root, false, extra);
    }

    protected static void createDummyConfigurationInRoot(String root, String... extra) throws Exception {
        createDummyConfiguration(HTTP_PORT, HTTP_MIN_PORT, PG_PORT, ILP_PORT, root, extra);
    }

    protected static void createDummyConfigurationWithTelemetryEnable(
            int httpPort,
            int httpMinPort,
            int pgPort,
            int ilpPort,
            String root,
            boolean telemetryEnable,
            String... extra
    ) throws Exception {
        final String confPath = root + Files.SEPARATOR + "conf";
        TestUtils.createTestPath(confPath);
        String file = confPath + Files.SEPARATOR + "server.conf";
        try (PrintWriter writer = new PrintWriter(file, CHARSET)) {
            // enable all services, but UDP; it has to be enabled per test
            writer.println(HTTP_ENABLED + "=true");
            writer.println(HTTP_MIN_ENABLED + "=true");
            writer.println(PG_ENABLED + "=true");
            writer.println(LINE_TCP_ENABLED + "=true");

            // disable services
            writer.println(HTTP_QUERY_CACHE_ENABLED + "=false");
            writer.println(PG_SELECT_CACHE_ENABLED + "=false");
            writer.println(PG_INSERT_CACHE_ENABLED + "=false");
            writer.println(CAIRO_WAL_ENABLED_DEFAULT + "=false");
            writer.println(METRICS_ENABLED + "=false");
            // The metrics job creates sys.metrics in the background at an arbitrary point after
            // start(), which makes any test that lists tables, takes a backup or injects file
            // faults nondeterministic. Tests that exercise persistence opt in explicitly.
            writer.println(METRICS_PERSIST_ENABLED + "=false");
            writer.println(MEMORY_USAGE_LOG_ENABLED + "=false");
            // The suite's commit mode, or a fuzz test class's own, so the end-to-end suites exercise the same
            // path as everything else. These classes extend AbstractTest rather than AbstractCairoTest, so they
            // never pass through Overrides and would otherwise follow the shipped default.
            // A caller that wants a different mode passes it in `extra`, which is written after this and
            // wins on a repeated key.
            writer.println(PropertyKey.CAIRO_COMMIT_MODE.getPropertyPath() + "=" + Overrides.getTestCommitMode());
            // For the same reason, the suite's batch read mode, so -Dquestdb.test.batch.read.mode=io reaches these suites.
            writer.println(PropertyKey.CAIRO_SQL_BATCH_READ_MODE.getPropertyPath() + "=" + Overrides.TEST_BATCH_READ_MODE);
            // And the suite's query engine, so -Dquestdb.test.query.engine=batch reaches end-to-end suites.
            writer.println(PropertyKey.CAIRO_SQL_QUERY_ENGINE.getPropertyPath() + "=" + Overrides.getTestQueryEngine().getName());
            writer.println(TELEMETRY_ENABLED + "=" + telemetryEnable);
            writer.println(TELEMETRY_DISABLE_COMPLETELY + "=" + !telemetryEnable);

            // configure endpoints
            writer.println(HTTP_BIND_TO + "=0.0.0.0:" + httpPort);
            writer.println(HTTP_MIN_NET_BIND_TO + "=0.0.0.0:" + httpMinPort);
            writer.println(PG_NET_BIND_TO + "=0.0.0.0:" + pgPort);
            writer.println(LINE_TCP_NET_BIND_TO + "=0.0.0.0:" + ilpPort);
            writer.println(LINE_UDP_BIND_TO + "=0.0.0.0:" + ilpPort);
            writer.println(LINE_UDP_RECEIVE_BUFFER_SIZE + "=" + ILP_BUFFER_SIZE);
            writer.println(HTTP_FROZEN_CLOCK + "=true");
            // TESTS ONLY: writer invariant checks, see Overrides
            writer.println(DEBUG_CAIRO_WRITER_INVARIANT_CHECK_ENABLED + "=true");

            // Do not configure worker pools, use default values, e.g. 3 shared pools
            writer.println(SHARED_WORKER_COUNT + "=2");

            // extra
            if (extra != null) {
                for (String s : extra) {
                    // '\' is interpreted by java.util.Properties as an escape character
                    // and we don't want that for Windows paths.
                    writer.println(s.replace("\\", "\\\\"));
                }
            }
        }

        // mime types
        file = confPath + Files.SEPARATOR + "mime.types";
        try (PrintWriter writer = new PrintWriter(file, CHARSET)) {
            writer.println("");
        }

        // note: nice try, but this is not used!
        // at this point LogFactory has been initialized already
        // logs
        file = confPath + Files.SEPARATOR + "log.conf";
        System.setProperty("out", file);
        try (PrintWriter writer = new PrintWriter(file, CHARSET)) {
            writer.println("writers=stdout");
            writer.println("w.stdout.class=io.questdb.log.LogConsoleWriter");
            writer.println("w.stdout.level=INFO");
        }
    }

    protected static long createDummyWebConsole() throws Exception {
        final String publicPath = root + Files.SEPARATOR + "public";
        TestUtils.createTestPath(publicPath);

        final String indexFile = publicPath + Files.SEPARATOR + "index.html";
        try (PrintWriter writer = new PrintWriter(indexFile, CHARSET)) {
            writer.print("<html><body><p>Dummy Web Console</p></body></html>");
        }

        try (Path indexPath = new Path().of(indexFile)) {
            return Files.getLastModified(indexPath.$());
        }
    }

    static void dropTable(SqlExecutionContext context, TableToken tableToken) throws Exception {
        CairoEngine cairoEngine = context.getCairoEngine();
        CharSequence dropSql = "DROP TABLE '" + tableToken.getTableName() + '\'';
        cairoEngine.execute(dropSql, context);
    }

    static String[] extendArgsWith(String[] args, String... moreArgs) {
        int argsLen = args.length;
        int extLen = moreArgs.length;
        int size = argsLen + extLen;
        if (size < 1) {
            Assert.fail("what are you trying to do?");
        }
        String[] extendedArgs = new String[size];
        System.arraycopy(args, 0, extendedArgs, 0, argsLen);
        System.arraycopy(moreArgs, 0, extendedArgs, argsLen, extLen);
        return extendedArgs;
    }

    protected static Connection getConnection(String username, String password, int port) throws SQLException {
        Properties properties = new Properties();
        properties.setProperty("user", username);
        properties.setProperty("password", password);
        final String url = String.format("jdbc:postgresql://127.0.0.1:%d/qdb", port);
        return DriverManager.getConnection(url, properties);
    }

    protected static String getPgConnectionUri(int pgPort) {
        return "jdbc:postgresql://127.0.0.1:" + pgPort + "/qdb";
    }

    @NotNull
    protected static Bootstrap newBootstrapWithEnvVariables(CharSequence root, Map<String, String> envs) {
        return newBootstrapWithEnvVariables(root, envs, null);
    }

    /**
     * As {@link #newBootstrapWithEnvVariables(CharSequence, Map)}, on the given files facade,
     * or on the default one when {@code ff} is null.
     */
    protected static Bootstrap newBootstrapWithEnvVariables(CharSequence root, Map<String, String> envs, @Nullable FilesFacade ff) {
        Map<String, String> env = new HashMap<>(System.getenv());
        env.putAll(envs);
        env.put(PropertyKey.CAIRO_SQL_COLUMN_ALIAS_EXPRESSION_ENABLED.getEnvVarName(), "false");
        return new Bootstrap(
                new PropBootstrapConfiguration() {
                    @Override
                    public Map<String, String> getEnv() {
                        return env;
                    }

                    @Override
                    public ServerConfiguration getServerConfiguration(Bootstrap bootstrap) throws Exception {
                        if (ff == null) {
                            return super.getServerConfiguration(bootstrap);
                        }
                        // as PropBootstrapConfiguration, on the given facade
                        return new DynamicPropServerConfiguration(
                                bootstrap.getRootDirectory(),
                                bootstrap.loadProperties(),
                                getEnv(),
                                bootstrap.getLog(),
                                bootstrap.getBuildInformation(),
                                ff,
                                bootstrap.getMicrosecondClock(),
                                FactoryProviderFactoryImpl.INSTANCE
                        );
                    }
                },
                getServerMainArgs(root)
        );
    }

    void assertFail(String message, String... args) {
        try {
            new Bootstrap(extendArgsWith(args, Bootstrap.SWITCH_USE_DEFAULT_LOG_FACTORY_CONFIGURATION));
            Assert.fail();
        } catch (Bootstrap.BootstrapException thr) {
            TestUtils.assertContains(thr.getMessage(), message);
        }
    }

    static {
        PG_CONNECTION_PROPERTIES.setProperty("user", "admin");
        PG_CONNECTION_PROPERTIES.setProperty("password", "quest");
        PG_CONNECTION_PROPERTIES.setProperty("sslmode", "disable");
        PG_CONNECTION_PROPERTIES.setProperty("binaryTransfer", "true");
    }
}
