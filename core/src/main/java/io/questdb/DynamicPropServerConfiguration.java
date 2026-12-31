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

package io.questdb;

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoConfigurationWrapper;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cutlass.http.HttpFullFatServerConfiguration;
import io.questdb.cutlass.http.HttpMinServerConfigurationWrapper;
import io.questdb.cutlass.http.HttpServerConfiguration;
import io.questdb.cutlass.http.HttpServerConfigurationWrapper;
import io.questdb.cutlass.json.JsonException;
import io.questdb.cutlass.line.tcp.LineTcpReceiverConfiguration;
import io.questdb.cutlass.line.tcp.LineTcpReceiverConfigurationWrapper;
import io.questdb.cutlass.line.udp.LineUdpReceiverConfiguration;
import io.questdb.cutlass.pgwire.PGConfiguration;
import io.questdb.cutlass.pgwire.PGConfigurationWrapper;
import io.questdb.cutlass.qwp.server.QwpUdpReceiverConfiguration;
import io.questdb.log.Log;
import io.questdb.log.LogFactory;
import io.questdb.log.LogRecord;
import io.questdb.metrics.MetricsConfiguration;
import io.questdb.mp.WorkerPoolConfiguration;
import io.questdb.mp.WorkerPoolConfigurationWrapper;
import io.questdb.std.FilesFacade;
import io.questdb.std.FilesFacadeImpl;
import io.questdb.std.ObjHashSet;
import io.questdb.std.datetime.MicrosecondClock;
import io.questdb.std.datetime.microtime.MicrosecondClockImpl;
import io.questdb.std.str.Path;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Paths;
import java.util.Arrays;
import java.util.HashSet;
import java.util.Iterator;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;


public class DynamicPropServerConfiguration implements ServerConfiguration, ConfigReloader {
    private static final Log LOG = LogFactory.getLog(DynamicPropServerConfiguration.class);
    private static final Set<? extends ConfigPropertyKey> dynamicProps = new HashSet<>(Arrays.asList(
            PropertyKey.PG_USER,
            PropertyKey.PG_PASSWORD,
            PropertyKey.PG_RO_USER_ENABLED,
            PropertyKey.PG_RO_USER,
            PropertyKey.PG_RO_PASSWORD,
            PropertyKey.PG_NAMED_STATEMENT_LIMIT,
            PropertyKey.PG_RECV_BUFFER_SIZE,
            PropertyKey.PG_SEND_BUFFER_SIZE,
            PropertyKey.PG_NET_CONNECTION_LIMIT,
            PropertyKey.PG_WORKER_FIBER_MAX_LIVE,
            PropertyKey.PG_WORKER_FIBER_MAX_RETAINED,
            PropertyKey.PG_WORKER_FIBER_MOUNT_BUDGET,
            PropertyKey.HTTP_ALLOWED_HOSTS,
            PropertyKey.HTTP_BROWSER_ALLOWED_ORIGINS,
            PropertyKey.HTTP_REQUEST_HEADER_BUFFER_SIZE,
            PropertyKey.HTTP_MULTIPART_HEADER_BUFFER_SIZE,
            PropertyKey.HTTP_RECV_BUFFER_SIZE,
            PropertyKey.HTTP_RECV_TIME_SLICE,
            PropertyKey.HTTP_SEND_BUFFER_SIZE,
            PropertyKey.HTTP_NET_CONNECTION_LIMIT,
            PropertyKey.HTTP_ILP_CONNECTION_LIMIT,
            PropertyKey.HTTP_EXPORT_CONNECTION_LIMIT,
            PropertyKey.HTTP_JSON_QUERY_CONNECTION_LIMIT,
            PropertyKey.HTTP_WORKER_FIBER_MAX_LIVE,
            PropertyKey.HTTP_WORKER_FIBER_MAX_RETAINED,
            PropertyKey.HTTP_WORKER_FIBER_MOUNT_BUDGET,
            PropertyKey.LINE_HTTP_MAX_RECV_BUFFER_SIZE,
            PropertyKey.LINE_TCP_NET_CONNECTION_LIMIT,
            PropertyKey.QUERY_TRACING_ENABLED,
            PropertyKey.CAIRO_MAT_VIEW_INSERT_AS_SELECT_BATCH_SIZE,
            PropertyKey.CAIRO_MAT_VIEW_ROWS_PER_QUERY_ESTIMATE,
            PropertyKey.CAIRO_MAT_VIEW_MAX_REFRESH_RETRIES,
            PropertyKey.CAIRO_MAT_VIEW_MAX_REFRESH_INTERVALS,
            PropertyKey.CAIRO_SQL_ASOF_JOIN_EVACUATION_THRESHOLD,
            PropertyKey.CAIRO_SQL_LEGACY_PLANNER_ENABLED,
            PropertyKey.CAIRO_SQL_ASOF_JOIN_SHORT_CIRCUIT_CACHE_CAPACITY,
            PropertyKey.CAIRO_SQL_JOIN_SYMBOL_TRANSLATION_CACHE_CAPACITY,
            PropertyKey.CAIRO_SQL_JIT_MAX_IN_LIST_SIZE_THRESHOLD,
            PropertyKey.CAIRO_PARQUET_EXPORT_COPY_REPORT_FREQUENCY_LINES,
            PropertyKey.CAIRO_SQL_COPY_EXPORT_ROOT,
            PropertyKey.CAIRO_SQL_COPIER_CHUNKED,
            PropertyKey.CAIRO_SQL_PARALLEL_LATEST_BY_ENABLED,
            PropertyKey.CAIRO_SQL_WINDOW_MAP_FUSION_ENABLED,
            PropertyKey.CAIRO_TABLE_STORAGE_CACHE_TTL,
            PropertyKey.CAIRO_WAL_APPLY_SUSPENDED_TABLES,
            PropertyKey.CAIRO_WAL_APPLY_SUSPENDED_WRITE_DENIED,
            PropertyKey.CAIRO_QUERY_MEMORY_LIMIT_BYTES,
            PropertyKey.CAIRO_MAT_VIEW_REFRESH_MEMORY_LIMIT_BYTES,
            PropertyKey.CAIRO_WAL_APPLY_MEMORY_LIMIT_BYTES,
            PropertyKey.CAIRO_LIVE_VIEW_REFRESH_MEMORY_LIMIT_BYTES,
            PropertyKey.MEMORY_USAGE_LOG_ENABLED,
            PropertyKey.MEMORY_USAGE_LOG_INTERVAL,
            PropertyKey.QWP_BROWSER_ALLOWED_ORIGINS,
            PropertyKey.QWP_EGRESS_COMPRESSION_FORCE_LEVEL,
            PropertyKey.MAT_VIEW_REFRESH_WORKER_FIBER_MAX_LIVE,
            PropertyKey.MAT_VIEW_REFRESH_WORKER_FIBER_MAX_RETAINED,
            PropertyKey.MAT_VIEW_REFRESH_WORKER_FIBER_MOUNT_BUDGET,
            PropertyKey.SHARED_NETWORK_WORKER_FIBER_MAX_LIVE,
            PropertyKey.SHARED_NETWORK_WORKER_FIBER_MAX_RETAINED,
            PropertyKey.SHARED_NETWORK_WORKER_FIBER_MOUNT_BUDGET,
            PropertyKey.SHARED_QUERY_WORKER_FIBER_MAX_LIVE,
            PropertyKey.SHARED_QUERY_WORKER_FIBER_MAX_RETAINED,
            PropertyKey.SHARED_QUERY_WORKER_FIBER_MOUNT_BUDGET
    ));
    private static final Function<String, ? extends ConfigPropertyKey> keyResolver = (k) -> {
        Optional<PropertyKey> prop = PropertyKey.getByString(k);
        return prop.orElse(null);
    };
    private final BuildInformation buildInformation;
    private final CairoConfigurationWrapper cairoConfig;
    private final ObjHashSet<String> changedKeys = new ObjHashSet<>();
    private final java.nio.file.Path confPath;
    private final boolean configReloadEnabled;
    private final @Nullable Map<String, String> env;
    private final FilesFacade filesFacade;
    private final FactoryProviderFactory fpf;
    private final boolean hasBootSharedQueryPool;
    private final HttpServerConfigurationWrapper httpServerConfig;
    private final String installRoot;
    private final LineTcpReceiverConfigurationWrapper lineTcpConfig;
    private final boolean loadAdditionalConfigurations;
    private final Log log;
    private final WorkerPoolConfigurationWrapper matViewRefreshPoolConfig;
    private final MemoryConfigurationWrapper memoryConfig;
    private final Metrics metrics;
    private final MicrosecondClock microsecondClock;
    private final HttpMinServerConfigurationWrapper minHttpServerConfig;
    private final PGConfigurationWrapper pgWireConfig;
    private final Properties properties;
    private final Object reloadLock = new Object();
    private final AtomicReference<PropServerConfiguration> serverConfig;
    private final WorkerPoolConfigurationWrapper sharedNetworkPoolConfig;
    private final WorkerPoolConfigurationWrapper sharedQueryPoolConfig;
    private final WorkerPoolConfigurationWrapper sharedWritePoolConfig;
    private final @NotNull ConfigReloader.WatchRegistry watchRegistry = new WatchRegistry();
    private long version;

    public DynamicPropServerConfiguration(
            String installRoot,
            Properties properties,
            @Nullable Map<String, String> env,
            Log log,
            BuildInformation buildInformation,
            FilesFacade filesFacade,
            MicrosecondClock microsecondClock,
            FactoryProviderFactory fpf,
            boolean loadAdditionalConfigurations
    ) throws ServerConfigurationException, JsonException {
        this.installRoot = installRoot;
        this.properties = properties;
        this.env = env;
        this.log = log;
        this.buildInformation = buildInformation;
        this.filesFacade = filesFacade;
        this.microsecondClock = microsecondClock;
        this.fpf = fpf;
        this.loadAdditionalConfigurations = loadAdditionalConfigurations;
        final PropServerConfiguration serverConfig = new PropServerConfiguration(
                installRoot,
                properties,
                dynamicProps,
                env,
                log,
                buildInformation,
                filesFacade,
                microsecondClock,
                fpf,
                loadAdditionalConfigurations
        );
        this.metrics = serverConfig.getMetrics();
        this.hasBootSharedQueryPool = serverConfig.getSharedWorkerPoolQueryConfiguration().getWorkerCount() > 0;
        this.serverConfig = new AtomicReference<>(serverConfig);
        this.cairoConfig = new CairoConfigurationWrapper(this.metrics);
        this.minHttpServerConfig = new HttpMinServerConfigurationWrapper(this.metrics);
        this.httpServerConfig = new HttpServerConfigurationWrapper(this.metrics);
        this.lineTcpConfig = new LineTcpReceiverConfigurationWrapper(this.metrics);
        this.matViewRefreshPoolConfig = new WorkerPoolConfigurationWrapper();
        this.memoryConfig = new MemoryConfigurationWrapper();
        this.pgWireConfig = new PGConfigurationWrapper(this.metrics);
        this.sharedNetworkPoolConfig = new WorkerPoolConfigurationWrapper();
        this.sharedQueryPoolConfig = new WorkerPoolConfigurationWrapper();
        this.sharedWritePoolConfig = new WorkerPoolConfigurationWrapper();
        reloadNestedConfigurations(serverConfig);
        this.version = 0;
        this.confPath = Paths.get(getCairoConfiguration().getConfRoot().toString(), Bootstrap.CONFIG_FILE);
        this.configReloadEnabled = serverConfig.isConfigReloadEnabled();
    }

    public DynamicPropServerConfiguration(
            String installRoot,
            Properties properties,
            @Nullable Map<String, String> env,
            Log log,
            BuildInformation buildInformation,
            FilesFacade filesFacade,
            MicrosecondClock microsecondClock,
            FactoryProviderFactory fpf
    ) throws ServerConfigurationException, JsonException {
        this(
                installRoot,
                properties,
                env,
                log,
                buildInformation,
                filesFacade,
                microsecondClock,
                fpf,
                true
        );
    }

    public DynamicPropServerConfiguration(
            String installRoot,
            Properties properties,
            @Nullable Map<String, String> env,
            Log log,
            BuildInformation buildInformation
    ) throws ServerConfigurationException, JsonException {
        this(
                installRoot,
                properties,
                env,
                log,
                buildInformation,
                FilesFacadeImpl.INSTANCE,
                MicrosecondClockImpl.INSTANCE,
                (_, _, _) -> DefaultFactoryProvider.INSTANCE,
                true
        );
    }

    // used in ent
    public static boolean updateSupportedProperties(
            Properties oldProperties,
            Properties newProperties,
            Set<? extends ConfigPropertyKey> reloadableProps,
            Function<String, ? extends ConfigPropertyKey> keyResolver,
            ObjHashSet<String> changedKeys,
            Log log
    ) {
        changedKeys.clear();
        boolean changed = false;
        // Compare the new and existing properties
        for (Map.Entry<Object, Object> entry : newProperties.entrySet()) {
            final String key = (String) entry.getKey();
            final String oldVal = oldProperties.getProperty(key);
            if (oldVal == null || !oldVal.equals(entry.getValue())) {
                final ConfigPropertyKey propKey = keyResolver.apply(key);
                if (propKey == null) {
                    // Check if this is a .file property for a sensitive reloadable property
                    if (key.endsWith(PropServerConfiguration.SECRET_FILE_PROPERTY_SUFFIX)) {
                        String baseKey = key.substring(0, key.length() - PropServerConfiguration.SECRET_FILE_PROPERTY_SUFFIX.length());
                        ConfigPropertyKey basePropKey = keyResolver.apply(baseKey);
                        if (basePropKey != null && basePropKey.isSensitive() && reloadableProps.contains(basePropKey)) {
                            log.info().$("reloaded config option [update, key=").$(key).I$();
                            oldProperties.setProperty(key, (String) entry.getValue());
                            changed = true;
                            changedKeys.add(basePropKey.getPropertyPath());
                            continue;
                        }
                    }
                    log.error().$("unknown property, ignoring [update, key=").$(key).I$();
                    continue;
                }

                if (reloadableProps.contains(propKey)) {
                    final LogRecord rec = log.info().$("reloaded config option [update, key=").$(key);
                    if (!propKey.isSensitive()) {
                        rec
                                .$(", oldValue=").$(oldVal)
                                .$(", newValue=").$((String) entry.getValue());
                    }
                    rec.I$();

                    oldProperties.setProperty(key, (String) entry.getValue());
                    changed = true;
                    changedKeys.add(propKey.getPropertyPath());
                } else {
                    log.advisory().$("property ").$(key).$(" was modified in the config file but cannot be reloaded. Ignoring new value").$();
                }
            }
        }

        // Check for any old reloadable properties that have been removed in the new config
        Iterator<Object> oldPropsIter = oldProperties.keySet().iterator();
        while (oldPropsIter.hasNext()) {
            final Object key = oldPropsIter.next();
            if (!newProperties.containsKey(key)) {
                final ConfigPropertyKey propKey = keyResolver.apply((String) key);
                if (propKey == null) {
                    // Check if this is a .file property for a sensitive reloadable property
                    String keyStr = (String) key;
                    if (keyStr.endsWith(PropServerConfiguration.SECRET_FILE_PROPERTY_SUFFIX)) {
                        String baseKey = keyStr.substring(0, keyStr.length() - PropServerConfiguration.SECRET_FILE_PROPERTY_SUFFIX.length());
                        ConfigPropertyKey basePropKey = keyResolver.apply(baseKey);
                        if (basePropKey != null && basePropKey.isSensitive() && reloadableProps.contains(basePropKey)) {
                            log.info().$("reloaded config option [remove, key=").$(key).I$();
                            oldPropsIter.remove();
                            changed = true;
                            changedKeys.add(basePropKey.getPropertyPath());
                            continue;
                        }
                    }
                    log.error().$("unknown property, ignoring [remove, key=").$(key).I$();
                    continue;
                }

                if (reloadableProps.contains(propKey)) {
                    final LogRecord rec = log.info().$("reloaded config option [remove, key=").$(key);
                    if (!propKey.isSensitive()) {
                        rec.$(", value=").$(oldProperties.getProperty((String) key));
                    }
                    rec.I$();

                    oldPropsIter.remove();
                    changedKeys.add(propKey.getPropertyPath());
                    changed = true;
                } else {
                    log.advisory().$("property ").$(key).$(" was removed from the config file but cannot be reloaded. Ignoring").$();
                }
            }
        }
        return changed;
    }

    @Override
    public CairoConfiguration getCairoConfiguration() {
        return cairoConfig;
    }

    @Override
    public WorkerPoolConfiguration getExportPoolConfiguration() {
        // nested object is kept non-reloadable
        return serverConfig.get().getExportPoolConfiguration();
    }

    @Override
    public FactoryProvider getFactoryProvider() {
        return serverConfig.get().getFactoryProvider();
    }

    @Override
    public HttpServerConfiguration getHttpMinServerConfiguration() {
        return minHttpServerConfig;
    }

    @Override
    public HttpFullFatServerConfiguration getHttpServerConfiguration() {
        return httpServerConfig;
    }

    @Override
    public LineTcpReceiverConfiguration getLineTcpReceiverConfiguration() {
        return lineTcpConfig;
    }

    @Override
    public LineUdpReceiverConfiguration getLineUdpReceiverConfiguration() {
        // nested object is kept non-reloadable
        return serverConfig.get().getLineUdpReceiverConfiguration();
    }

    @Override
    public WorkerPoolConfiguration getLiveViewRefreshPoolConfiguration() {
        // nested object is kept non-reloadable
        return serverConfig.get().getLiveViewRefreshPoolConfiguration();
    }

    @Override
    public WorkerPoolConfiguration getMatViewRefreshPoolConfiguration() {
        return matViewRefreshPoolConfig;
    }

    @Override
    public MemoryConfiguration getMemoryConfiguration() {
        return memoryConfig;
    }

    @Override
    public Metrics getMetrics() {
        return metrics;
    }

    @Override
    public MetricsConfiguration getMetricsConfiguration() {
        // nested object is kept non-reloadable
        return serverConfig.get().getMetricsConfiguration();
    }

    @Override
    public PGConfiguration getPGWireConfiguration() {
        return pgWireConfig;
    }

    @Override
    public PublicPassthroughConfiguration getPublicPassthroughConfiguration() {
        // nested object is kept non-reloadable
        return serverConfig.get().getPublicPassthroughConfiguration();
    }

    @Override
    public QwpUdpReceiverConfiguration getQwpUdpReceiverConfiguration() {
        // nested object is kept non-reloadable
        return serverConfig.get().getQwpUdpReceiverConfiguration();
    }

    @Override
    public WorkerPoolConfiguration getSharedWorkerPoolNetworkConfiguration() {
        return sharedNetworkPoolConfig;
    }

    @Override
    public WorkerPoolConfiguration getSharedWorkerPoolQueryConfiguration() {
        return sharedQueryPoolConfig;
    }

    @Override
    public WorkerPoolConfiguration getSharedWorkerPoolWriteConfiguration() {
        return sharedWritePoolConfig;
    }

    @Override
    public long getVersion() {
        return version;
    }

    @Override
    public WorkerPoolConfiguration getViewCompilerPoolConfiguration() {
        // nested object is kept non-reloadable
        return serverConfig.get().getViewCompilerPoolConfiguration();
    }

    @Override
    public WorkerPoolConfiguration getWalApplyPoolConfiguration() {
        // nested object is kept non-reloadable
        return serverConfig.get().getWalApplyPoolConfiguration();
    }

    @Override
    public void init(CairoEngine engine, FreeOnExit freeOnExit) {
        serverConfig.get().init(this, engine, freeOnExit);
        if (configReloadEnabled) {
            engine.setConfigReloader(this);
        }
    }

    @Override
    public boolean reload() {
        try (Path p = new Path()) {
            p.of(confPath.toString());

            synchronized (reloadLock) {
                // Check that the file has been modified since the last trigger
                // Then load the config properties
                changedKeys.clear();

                Properties newProperties = new Properties();
                try (InputStream is = java.nio.file.Files.newInputStream(confPath)) {
                    newProperties.load(is);
                } catch (IOException exc) {
                    LOG.error().$(exc).$();
                    return false;
                }

                // Fast-path: skip property comparison if properties are equal
                Properties candidateProperties = new Properties();
                candidateProperties.putAll(properties);
                boolean propsChanged = false;
                if (!newProperties.equals(candidateProperties)) {
                    propsChanged = updateSupportedProperties(candidateProperties, newProperties, dynamicProps, keyResolver, changedKeys, LOG);
                }

                boolean secretFilesChanged;
                try {
                    secretFilesChanged = checkSecretFileChanges(newProperties, changedKeys);
                } catch (CairoException e) {
                    changedKeys.clear();
                    LOG.error().$("could not read secret file, reload aborted [error=").$((Throwable) e).I$();
                    return false;
                }

                if (propsChanged || secretFilesChanged) {
                    if (reload0(candidateProperties)) {
                        properties.clear();
                        properties.putAll(candidateProperties);
                        LOG.info().$("reloaded, [file=").$(confPath).I$();
                        watchRegistry.notifyWatchers(changedKeys);
                        LOG.info().$("notified config change listeners").$();
                        return true;
                    }
                    changedKeys.clear();
                    return false;
                }
                LOG.info().$("nothing to reload [file=").$(confPath).I$();
            }
        }
        return false;
    }

    @Override
    public void unwatch(long watchId) {
        watchRegistry.unwatch(watchId);
    }

    @Override
    public long watch(Listener listener) {
        return watchRegistry.watch(listener);
    }

    /**
     * Checks if any secret file contents have changed since the last reload.
     * For sensitive properties that use .file suffix, reads the current file content
     * and compares it against the previously loaded value.
     *
     * @param currentProperties the current properties (to find .file paths)
     * @param changedKeys       set to record which keys changed
     * @return true if any secret file content has changed, false if no changes
     * @throws CairoException if a secret file cannot be read
     */
    private boolean checkSecretFileChanges(Properties currentProperties, ObjHashSet<String> changedKeys) {
        boolean changed = false;
        PropServerConfiguration currentConfig = serverConfig.get();
        var allPairs = currentConfig.getCairoConfiguration().getAllPairs();
        if (allPairs == null) {
            return false;
        }

        for (ConfigPropertyKey key : dynamicProps) {
            if (!key.isSensitive()) {
                continue;
            }

            // Check for secret file path (env var or property)
            String secretFilePath = currentConfig.getSecretFilePath(currentProperties, env, key);
            if (secretFilePath == null || secretFilePath.isEmpty()) {
                continue;
            }

            // Read current file content - throws CairoException if file cannot be read
            String currentFileContent = currentConfig.readSecretFromFile(secretFilePath);

            // Get previously loaded value
            ConfigPropertyValue previousValue = allPairs.get(key);
            if (previousValue == null) {
                continue;
            }

            String previousContent = previousValue.getValue();

            // Compare content
            if (!currentFileContent.equals(previousContent)) {
                LOG.info().$("secret file content changed [key=").$(key.getPropertyPath()).I$();
                changed = true;
                changedKeys.add(key.getPropertyPath());
            }
        }

        return changed;
    }

    private boolean reload0(Properties candidateProperties) {
        PropServerConfiguration newConfig;
        try {
            newConfig = new PropServerConfiguration(
                    installRoot,
                    candidateProperties,
                    dynamicProps,
                    env,
                    log,
                    buildInformation,
                    filesFacade,
                    microsecondClock,
                    fpf,
                    loadAdditionalConfigurations
            );
        } catch (ServerConfigurationException | JsonException e) {
            log.error().$(e).$();
            return false;
        }

        if (!hasBootSharedQueryPool && newConfig.getCairoConfiguration().isSqlParallelLatestByEnabled()) {
            log.error()
                    .$("reload rejected: cairo.sql.parallel.latest.by.enabled cannot be enabled dynamically ")
                    .$("without a shared query worker pool; restart the server to apply")
                    .$();
            return false;
        }

        final PropServerConfiguration oldConfig = serverConfig.get();
        // Move the factory provider to the new config instead of creating a new one.
        newConfig.reinit(oldConfig.getFactoryProvider());
        serverConfig.set(newConfig);
        reloadNestedConfigurations(newConfig);
        version++;
        return true;
    }

    private void reloadNestedConfigurations(PropServerConfiguration serverConfig) {
        cairoConfig.setDelegate(serverConfig.getCairoConfiguration());
        minHttpServerConfig.setDelegate(serverConfig.getHttpMinServerConfiguration());
        httpServerConfig.setDelegate(serverConfig.getHttpServerConfiguration());
        lineTcpConfig.setDelegate(serverConfig.getLineTcpReceiverConfiguration());
        matViewRefreshPoolConfig.setDelegate(serverConfig.getMatViewRefreshPoolConfiguration());
        memoryConfig.setDelegate(serverConfig.getMemoryConfiguration());
        pgWireConfig.setDelegate(serverConfig.getPGWireConfiguration());
        sharedNetworkPoolConfig.setDelegate(serverConfig.getSharedWorkerPoolNetworkConfiguration());
        sharedQueryPoolConfig.setDelegate(serverConfig.getSharedWorkerPoolQueryConfiguration());
        sharedWritePoolConfig.setDelegate(serverConfig.getSharedWorkerPoolWriteConfiguration());
    }
}
