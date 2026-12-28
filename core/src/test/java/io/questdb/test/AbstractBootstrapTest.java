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
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoConfigurationWrapper;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.read.ColumnReadMode;
import io.questdb.cairo.read.ScanReadMode;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.std.Files;
import io.questdb.std.FilesFacade;
import io.questdb.std.FilesFacadeImpl;
import io.questdb.std.Misc;
import io.questdb.std.Os;
import io.questdb.std.str.Path;
import io.questdb.test.cairo.Overrides;
import io.questdb.test.cairo.TestExecutionConfig;
import io.questdb.test.cairo.TestExecutionMode;
import io.questdb.test.tools.TestUtils;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;
import org.junit.AfterClass;
import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.Rule;
import org.junit.rules.Timeout;
import org.postgresql.util.PSQLException;

import java.io.IOException;
import java.io.PrintWriter;
import java.nio.charset.StandardCharsets;
import java.nio.file.Paths;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.util.HashMap;
import java.util.List;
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
    private static final String DEFAULT_BATCH_READ_MODE_MARKER = "# questdb.test.default.batch.read.mode";
    private static final String DEFAULT_QUERY_ENGINE_MARKER = "# questdb.test.default.query.engine";
    @Rule
    public Timeout timeout = Timeout.builder()
            .withTimeout(20 * 60 * 1000, TimeUnit.MILLISECONDS)
            .withLookingForStuckThread(true)
            .build();

    public static ServerConfiguration newTestServerConfiguration(
            Bootstrap bootstrap,
            Map<String, String> env,
            @Nullable Map<String, String> explicitEnvs,
            @Nullable FilesFacade ff
    ) throws Exception {
        final Properties props = bootstrap.loadProperties();
        final ServerConfPins serverConfPins = inspectServerConfPins(bootstrap.getRootDirectory(), props);
        final boolean isExplicitEnvReadMode = explicitEnvs != null
                && (explicitEnvs.containsKey(CAIRO_SQL_BATCH_READ_MODE.getEnvVarName())
                || explicitEnvs.containsKey(CAIRO_SQL_BATCH_READ_DIRECT_IO_ENABLED.getEnvVarName()));
        final boolean isExplicitEnvQueryEngine = explicitEnvs != null
                && explicitEnvs.containsKey(CAIRO_SQL_QUERY_ENGINE.getEnvVarName());
        final boolean isPinnedReadMode = isExplicitEnvReadMode || serverConfPins.isReadModePinned();
        final boolean isPinnedQueryEngine = isExplicitEnvQueryEngine || serverConfPins.isQueryEnginePinned();
        final boolean isRandomizeReadMode = TestExecutionMode.isRandomReadMode() && !isPinnedReadMode;
        final boolean isRandomizeQueryEngine = TestExecutionMode.isRandomEngine() && !isPinnedQueryEngine;
        final FilesFacade effectiveFf = ff != null ? ff : FilesFacadeImpl.INSTANCE;
        return new DynamicPropServerConfiguration(
                bootstrap.getRootDirectory(),
                props,
                env,
                bootstrap.getLog(),
                bootstrap.getBuildInformation(),
                effectiveFf,
                bootstrap.getMicrosecondClock(),
                FactoryProviderFactoryImpl.INSTANCE
        ) {
            private volatile CairoConfiguration wrappedCairoConfig;

            @Override
            public CairoConfiguration getCairoConfiguration() {
                CairoConfiguration config = wrappedCairoConfig;
                if (config == null) {
                    config = new BootstrapTestCairoConfiguration(
                            super.getCairoConfiguration(),
                            isPinnedReadMode,
                            isPinnedQueryEngine,
                            isRandomizeReadMode,
                            isRandomizeQueryEngine
                    );
                    wrappedCairoConfig = config;
                }
                return config;
            }
        };
    }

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
            boolean hasExplicitExtraReadMode = false;
            boolean hasExplicitExtraQueryEngine = false;
            if (extra != null) {
                final String readModeKey = CAIRO_SQL_BATCH_READ_MODE.getPropertyPath();
                final String directIoKey = CAIRO_SQL_BATCH_READ_DIRECT_IO_ENABLED.getPropertyPath();
                final String engineKey = CAIRO_SQL_QUERY_ENGINE.getPropertyPath();
                for (String s : extra) {
                    final String key = extractPropertyKey(s);
                    if (readModeKey.equals(key) || directIoKey.equals(key)) {
                        hasExplicitExtraReadMode = true;
                    } else if (engineKey.equals(key)) {
                        hasExplicitExtraQueryEngine = true;
                    }
                }
            }
            // The suite's commit mode, or a fuzz test class's own, so the end-to-end suites exercise the same
            // path as everything else. These classes extend AbstractTest rather than AbstractCairoTest, so they
            // never pass through Overrides and would otherwise follow the shipped default.
            // A caller that wants a different mode passes it in `extra`, which is written after this and
            // wins on a repeated key.
            writer.println(PropertyKey.CAIRO_COMMIT_MODE.getPropertyPath() + "=" + Overrides.getTestCommitMode());
            // For the same reason, the suite's batch read mode, so -Dquestdb.test.batch.read.mode reaches these suites.
            if (!hasExplicitExtraReadMode) {
                writer.println(DEFAULT_BATCH_READ_MODE_MARKER);
            }
            writer.println(PropertyKey.CAIRO_SQL_BATCH_READ_MODE.getPropertyPath() + "=" + Overrides.getBootstrapBatchReadModeName());
            if (Overrides.isBootstrapDirectIoEnabled()) {
                writer.println(PropertyKey.CAIRO_SQL_BATCH_READ_DIRECT_IO_ENABLED.getPropertyPath() + "=true");
            }
            // And the suite's query engine, so -Dquestdb.test.query.engine reaches end-to-end suites.
            if (!hasExplicitExtraQueryEngine) {
                writer.println(DEFAULT_QUERY_ENGINE_MARKER);
            }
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
                        return newTestServerConfiguration(bootstrap, env, envs, ff);
                    }
                },
                getServerMainArgs(root)
        );
    }

    private static @Nullable String extractPropertyKey(@Nullable String line) {
        if (line == null) {
            return null;
        }
        final int len = line.length();
        int i = 0;
        while (i < len && isPropertiesWhitespace(line.charAt(i))) {
            i++;
        }
        if (i >= len) {
            return null;
        }
        final char first = line.charAt(i);
        if (first == '#' || first == '!') {
            return null;
        }
        final StringBuilder key = new StringBuilder();
        while (i < len) {
            final char c = line.charAt(i);
            if (c == '\\' && i + 1 < len) {
                key.append(line.charAt(i + 1));
                i += 2;
                continue;
            }
            if (c == '=' || c == ':' || isPropertiesWhitespace(c)) {
                break;
            }
            key.append(c);
            i++;
        }
        return key.isEmpty() ? null : key.toString();
    }

    private static ServerConfPins inspectServerConfPins(String rootDir, Properties props) {
        final String readModeKey = CAIRO_SQL_BATCH_READ_MODE.getPropertyPath();
        final String directIoKey = CAIRO_SQL_BATCH_READ_DIRECT_IO_ENABLED.getPropertyPath();
        final String engineKey = CAIRO_SQL_QUERY_ENGINE.getPropertyPath();
        final boolean hasReadModeProp = props.containsKey(readModeKey) || props.containsKey(directIoKey);
        final boolean hasEngineProp = props.containsKey(engineKey);
        if (!hasReadModeProp && !hasEngineProp) {
            return new ServerConfPins(false, false);
        }
        final java.nio.file.Path confFile = Paths.get(rootDir, "conf", "server.conf");
        if (!java.nio.file.Files.isRegularFile(confFile)) {
            return new ServerConfPins(hasReadModeProp, hasEngineProp);
        }
        try {
            final List<String> lines = java.nio.file.Files.readAllLines(confFile, StandardCharsets.UTF_8);
            boolean hasDefaultReadModeMarker = false;
            boolean hasDefaultEngineMarker = false;
            int readModeEntries = 0;
            int directIoEntries = 0;
            int engineEntries = 0;
            for (int i = 0, n = lines.size(); i < n; i++) {
                final String line = lines.get(i);
                final String trimmed = line.trim();
                if (DEFAULT_BATCH_READ_MODE_MARKER.equals(trimmed)) {
                    hasDefaultReadModeMarker = true;
                    continue;
                }
                if (DEFAULT_QUERY_ENGINE_MARKER.equals(trimmed)) {
                    hasDefaultEngineMarker = true;
                    continue;
                }
                final String key = extractPropertyKey(line);
                if (readModeKey.equals(key)) {
                    readModeEntries++;
                } else if (directIoKey.equals(key)) {
                    directIoEntries++;
                } else if (engineKey.equals(key)) {
                    engineEntries++;
                }
            }
            final int expectedDefaultDirectIo = Overrides.isBootstrapDirectIoEnabled() ? 1 : 0;
            final boolean isReadModePinned = hasReadModeProp
                    && (!hasDefaultReadModeMarker || readModeEntries > 1 || directIoEntries > expectedDefaultDirectIo);
            final boolean isQueryEnginePinned = hasEngineProp
                    && (!hasDefaultEngineMarker || engineEntries > 1);
            return new ServerConfPins(isReadModePinned, isQueryEnginePinned);
        } catch (IOException e) {
            return new ServerConfPins(hasReadModeProp, hasEngineProp);
        }
    }

    private static boolean isPropertiesWhitespace(char c) {
        return c == ' ' || c == '\t' || c == '\f';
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

    void assertFail(String message, String... args) {
        try {
            new Bootstrap(extendArgsWith(args, Bootstrap.SWITCH_USE_DEFAULT_LOG_FACTORY_CONFIGURATION));
            Assert.fail();
        } catch (Bootstrap.BootstrapException thr) {
            TestUtils.assertContains(thr.getMessage(), message);
        }
    }

    private static final class BootstrapTestCairoConfiguration extends CairoConfigurationWrapper implements TestExecutionConfig {
        private final boolean isPinnedQueryEngine;
        private final boolean isPinnedReadMode;
        private final boolean isRandomizeQueryEngine;
        private final boolean isRandomizeReadMode;

        private BootstrapTestCairoConfiguration(
                CairoConfiguration delegate,
                boolean isPinnedReadMode,
                boolean isPinnedQueryEngine,
                boolean isRandomizeReadMode,
                boolean isRandomizeQueryEngine
        ) {
            super(delegate);
            this.isPinnedReadMode = isPinnedReadMode;
            this.isPinnedQueryEngine = isPinnedQueryEngine;
            this.isRandomizeReadMode = isRandomizeReadMode;
            this.isRandomizeQueryEngine = isRandomizeQueryEngine;
        }

        @Override
        public ColumnReadMode getBatchReadMode() {
            if (isRandomizeReadMode) {
                return TestExecutionMode.observeTestReadMode().isExplicit() ? ColumnReadMode.IO : ColumnReadMode.MMAP;
            }
            return super.getBatchReadMode();
        }

        @Override
        public QueryEngine getSqlQueryEngine() {
            if (isRandomizeQueryEngine && !isSqlLegacyPlannerEnabled()) {
                return TestExecutionMode.getTestQueryEngine();
            }
            return super.getSqlQueryEngine();
        }

        @Override
        public boolean isBatchReadDirectIoEnabled() {
            if (isRandomizeReadMode) {
                return TestExecutionMode.observeTestReadMode().isDirectIo();
            }
            return super.isBatchReadDirectIoEnabled();
        }

        @Override
        public boolean isBatchReadModePinned() {
            return isPinnedReadMode;
        }

        @Override
        public boolean isQueryEnginePinned() {
            return isPinnedQueryEngine;
        }

        @Override
        public ScanReadMode resolveBatchReadMode() {
            if (isRandomizeReadMode) {
                return TestExecutionMode.drawQueryReadMode();
            }
            final ScanReadMode mode = super.resolveBatchReadMode();
            TestExecutionMode.recordActiveReadMode(mode);
            return mode;
        }

        @Override
        public QueryEngine resolveSqlQueryEngine(QueryEngine current) {
            if (isRandomizeQueryEngine && !isSqlLegacyPlannerEnabled() && !TestExecutionMode.isEnginePinnedOrObserved()) {
                return TestExecutionMode.drawQueryEngine();
            }
            if (TestExecutionMode.isAnyRandomActive()) {
                TestExecutionMode.beginQueryContext(current);
            }
            return current;
        }
    }

    private record ServerConfPins(boolean isReadModePinned, boolean isQueryEnginePinned) {
    }

    static {
        PG_CONNECTION_PROPERTIES.setProperty("user", "admin");
        PG_CONNECTION_PROPERTIES.setProperty("password", "quest");
        PG_CONNECTION_PROPERTIES.setProperty("sslmode", "disable");
        PG_CONNECTION_PROPERTIES.setProperty("binaryTransfer", "true");
    }
}
