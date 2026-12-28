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

import io.questdb.DefaultFactoryProvider;
import io.questdb.FactoryProvider;
import io.questdb.TelemetryJob;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.SecurityContext;
import io.questdb.cairo.SqlJitMode;
import io.questdb.cairo.read.ColumnReadMode;
import io.questdb.cairo.read.ScanReadMode;
import io.questdb.cairo.security.AllowAllSecurityContext;
import io.questdb.cairo.security.SecurityContextFactory;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.SqlExecutionCircuitBreakerConfiguration;
import io.questdb.cutlass.http.DefaultHttpServerConfiguration;
import io.questdb.cutlass.http.HttpRequestHandler;
import io.questdb.cutlass.http.HttpRequestHandlerFactory;
import io.questdb.cutlass.http.HttpServer;
import io.questdb.cutlass.http.processors.ExportQueryProcessor;
import io.questdb.cutlass.http.processors.HealthCheckProcessor;
import io.questdb.cutlass.http.processors.JsonQueryProcessor;
import io.questdb.cutlass.http.processors.SqlValidationProcessor;
import io.questdb.cutlass.http.processors.StaticContentProcessorFactory;
import io.questdb.cutlass.http.processors.TableStatusCheckProcessor;
import io.questdb.cutlass.http.processors.TextImportProcessor;
import io.questdb.cutlass.parquet.CopyExportRequestJob;
import io.questdb.cutlass.text.CopyImportRequestJob;
import io.questdb.griffin.DefaultSqlExecutionCircuitBreakerConfiguration;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.QueryFutureUpdateListener;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.log.Log;
import io.questdb.log.LogFactory;
import io.questdb.mp.EagerThreadSetup;
import io.questdb.mp.Job;
import io.questdb.mp.SOCountDownLatch;
import io.questdb.mp.WorkerPool;
import io.questdb.network.PlainSocketFactory;
import io.questdb.network.SocketFactory;
import io.questdb.std.Chars;
import io.questdb.std.FilesFacade;
import io.questdb.std.Misc;
import io.questdb.std.ObjHashSet;
import io.questdb.std.datetime.MicrosecondClock;
import io.questdb.std.datetime.NanosecondClock;
import io.questdb.std.datetime.millitime.MillisecondClock;
import io.questdb.std.datetime.nanotime.NanosecondClockImpl;
import io.questdb.test.cairo.DefaultTestCairoConfiguration;
import io.questdb.test.cairo.TestExecutionConfig;
import io.questdb.test.cairo.TestExecutionMode;
import io.questdb.test.mp.TestWorkerPool;
import io.questdb.test.std.TestFilesFacadeImpl;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;
import org.junit.Assert;

import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.LongSupplier;

import static io.questdb.test.tools.TestUtils.assertMemoryLeak;

public class HttpQueryTestBuilder {

    private static final Log LOG = LogFactory.getLog(HttpQueryTestBuilder.class);
    private ColumnReadMode batchReadMode;
    private MillisecondClock circuitBreakerClock;
    private String copyExportRoot;
    private String copyInputRoot;
    private FactoryProvider factoryProvider;
    private FilesFacade filesFacade = new TestFilesFacadeImpl();
    private int forceRecvFragmentationChunkSize = Integer.MAX_VALUE;
    private int forceSendFragmentationChunkSize = Integer.MAX_VALUE;
    private byte httpHealthCheckAuthType = SecurityContext.AUTH_TYPE_NONE;
    private HttpServer httpServer;
    private byte httpStaticContentAuthType = SecurityContext.AUTH_TYPE_NONE;
    private int jitMode = SqlJitMode.JIT_MODE_ENABLED;
    private long maxWriterWaitTimeout = 30_000L;
    private MicrosecondClock microsecondClock;
    private NanosecondClock nanosecondClock = NanosecondClockImpl.INSTANCE;
    private QueryEngine queryEngine;
    private QueryFutureUpdateListener queryFutureUpdateListener;
    // Per-query native memory limit (cairo.query.memory.limit.bytes); -1 keeps the default.
    private long queryMemoryLimitBytes = -1;
    private long queryTimeout = -1;
    private SecurityContext securityContext = null;
    private int sendBufferSize = -1;
    private HttpServerConfigurationBuilder serverConfigBuilder;
    private SocketFactory socketFactory = PlainSocketFactory.INSTANCE;
    private long startWriterWaitTimeout = 500;
    private boolean telemetry;
    private String temp;
    private int workerCount = 1;

    public HttpServer getHttpServer() {
        return httpServer;
    }

    public int getWorkerCount() {
        return this.workerCount;
    }

    public void run(HttpClientCode code) throws Exception {
        run(null, code);
    }

    public void run(CairoConfiguration configuration, HttpClientCode code) throws Exception {
        assertMemoryLeak(() -> runNoLeakCheck(configuration, code));
    }

    public void runNoLeakCheck(CairoConfiguration configuration, HttpClientCode code) throws Exception {
        final String baseDir = temp;
        serverConfigBuilder
                .withBaseDir(baseDir)
                .withFactoryProvider(factoryProvider)
                .withStaticContentAuthRequired(httpStaticContentAuthType)
                .withHealthCheckAuthRequired(httpHealthCheckAuthType)
                .withNanosClock(nanosecondClock)
                .withForceSendFragmentationChunkSize(forceSendFragmentationChunkSize)
                .withForceRecvFragmentationChunkSize(forceRecvFragmentationChunkSize)
                .withQueryFutureUpdateListener(queryFutureUpdateListener)
                .withWorkerCount(workerCount);
        if (sendBufferSize != -1) {
            serverConfigBuilder.withSendBufferSize(sendBufferSize);
        }

        if (securityContext != null) {
            SecurityContextFactory securityContextFactory = (_, _) -> securityContext;

            serverConfigBuilder.withFactoryProvider(new DefaultFactoryProvider() {
                @Override
                public @NotNull SecurityContextFactory getSecurityContextFactory() {
                    return securityContextFactory;
                }
            });
        }
        final DefaultHttpServerConfiguration httpConfiguration = serverConfigBuilder.build(configuration);
        final WorkerPool workerPool = new TestWorkerPool(httpConfiguration);

        CairoConfiguration cairoConfiguration = configuration;
        if (cairoConfiguration == null) {
            cairoConfiguration = new HttpBuilderCairoConfiguration(baseDir);
        }
        try (
                CairoEngine engine = new CairoEngine(cairoConfiguration);
                HttpServer httpServer = new HttpServer(httpConfiguration, workerPool, socketFactory);
                SqlExecutionContext sqlExecutionContext = new SqlExecutionContextImpl(engine, 1).with(AllowAllSecurityContext.INSTANCE)
        ) {
            this.httpServer = httpServer;
            TelemetryJob telemetryJob = null;
            if (telemetry) {
                telemetryJob = new TelemetryJob(engine);
            }

            if (!Chars.isBlank(cairoConfiguration.getSqlCopyInputRoot())) {
                CopyImportRequestJob copyImportRequestJob = new CopyImportRequestJob(engine, workerCount);
                workerPool.assign(copyImportRequestJob);
                workerPool.freeOnExit(copyImportRequestJob);
            }

            if (!Chars.isBlank(cairoConfiguration.getSqlCopyExportRoot())) {
                final CopyExportRequestJob copyExportRequestJob = new CopyExportRequestJob(engine);
                workerPool.assign(copyExportRequestJob);
                workerPool.freeOnExit(copyExportRequestJob);
            }

            httpServer.bind(new StaticContentProcessorFactory(engine, httpConfiguration));

            httpServer.bind(new HttpRequestHandlerFactory() {
                @Override
                public ObjHashSet<String> getUrls() {
                    return new ObjHashSet<>() {{
                        add("/imp");
                        add("/upload");
                    }};
                }

                @Override
                public HttpRequestHandler newInstance() {
                    return new TextImportProcessor(engine, httpConfiguration.getJsonQueryProcessorConfiguration());
                }
            });

            httpServer.bind(new HttpRequestHandlerFactory() {
                @Override
                public ObjHashSet<String> getUrls() {
                    return new ObjHashSet<>() {{
                        add("/query");
                    }};
                }

                @Override
                public HttpRequestHandler newInstance() {
                    return new JsonQueryProcessor(
                            httpConfiguration.getJsonQueryProcessorConfiguration(),
                            engine,
                            workerCount
                    );
                }
            });

            httpServer.bind(new HttpRequestHandlerFactory() {
                @Override
                public ObjHashSet<String> getUrls() {
                    return httpConfiguration.getContextPathSqlValidation();
                }

                @Override
                public HttpRequestHandler newInstance() {
                    return new SqlValidationProcessor(httpConfiguration.getJsonQueryProcessorConfiguration(), engine, workerCount) {
                    };
                }
            });

            httpServer.bind(new HttpRequestHandlerFactory() {
                @Override
                public ObjHashSet<String> getUrls() {
                    return httpConfiguration.getContextPathExport();
                }

                @Override
                public HttpRequestHandler newInstance() {
                    return new ExportQueryProcessor(
                            httpConfiguration.getJsonQueryProcessorConfiguration(),
                            engine,
                            workerPool.getWorkerCount()
                    );
                }
            });

            httpServer.bind(new HttpRequestHandlerFactory() {
                @Override
                public ObjHashSet<String> getUrls() {
                    return httpConfiguration.getContextPathTableStatus();
                }

                @Override
                public HttpRequestHandler newInstance() {
                    return new TableStatusCheckProcessor(engine, httpConfiguration.getJsonQueryProcessorConfiguration());
                }
            });

            httpServer.bind(new HttpRequestHandlerFactory() {
                @Override
                public ObjHashSet<String> getUrls() {
                    return httpConfiguration.getContextPathExec();
                }

                @Override
                public HttpRequestHandler newInstance() {
                    return new JsonQueryProcessor(httpConfiguration.getJsonQueryProcessorConfiguration(), engine, 1);
                }
            });

            httpServer.bind(new HttpRequestHandlerFactory() {
                @Override
                public ObjHashSet<String> getUrls() {
                    return new ObjHashSet<>() {{
                        add("/status");
                    }};
                }

                @Override
                public HttpRequestHandler newInstance() {
                    return new HealthCheckProcessor(httpConfiguration);
                }
            });

            // A worker sets its jobs up when it starts, on its own thread: the HTTP server's job fills
            // the worker's pool of connection contexts, some 75 KiB of native memory. The test code
            // must not start before that. assertQuery() compares native memory before and after a
            // cursor, and counts a fill that lands in between as memory the cursor kept.
            final WorkerSetupLatch workerSetupLatch = new WorkerSetupLatch(workerPool.getWorkerCount());
            workerPool.assign(workerSetupLatch);
            workerPool.start(LOG);

            try {
                workerSetupLatch.await();
                code.run(engine, sqlExecutionContext);
            } finally {
                workerPool.haltAndAssertCleanForTest(WorkerPool.DEFAULT_HALT_TIMEOUT_NANOS);

                if (telemetryJob != null) {
                    Misc.free(telemetryJob);
                }
            }
        } finally {
            this.httpServer = null;
        }
    }

    public HttpQueryTestBuilder withAlterTableMaxWaitTimeout(long maxWriterWaitTimeout) {
        this.maxWriterWaitTimeout = maxWriterWaitTimeout;
        return this;
    }

    public HttpQueryTestBuilder withAlterTableStartWaitTimeout(long startWriterWaitTimeout) {
        this.startWriterWaitTimeout = startWriterWaitTimeout;
        return this;
    }

    /**
     * The way the server's batch scans read the column files of native partitions, whatever the suite's
     * {@code -Dquestdb.test.batch.read.mode}.
     */
    public HttpQueryTestBuilder withBatchReadMode(ColumnReadMode batchReadMode) {
        this.batchReadMode = batchReadMode;
        return this;
    }

    public HttpQueryTestBuilder withCircuitBreakerClock(MillisecondClock circuitBreakerClock) {
        this.circuitBreakerClock = circuitBreakerClock;
        return this;
    }
    public HttpQueryTestBuilder withCopyExportRoot(String copyExportRoot) {
        this.copyExportRoot = copyExportRoot;
        return this;
    }

    public HttpQueryTestBuilder withCopyInputRoot(String copyInputRoot) {
        this.copyInputRoot = copyInputRoot;
        return this;
    }

    public HttpQueryTestBuilder withFactoryProvider(FactoryProvider factoryProvider) {
        this.factoryProvider = factoryProvider;
        return this;
    }

    public HttpQueryTestBuilder withFilesFacade(FilesFacade ff) {
        this.filesFacade = ff;
        return this;
    }

    public HttpQueryTestBuilder withForceRecvFragmentationChunkSize(int forceRecvFragmentationChunkSize) {
        this.forceRecvFragmentationChunkSize = forceRecvFragmentationChunkSize;
        return this;
    }

    public HttpQueryTestBuilder withForceSendFragmentationChunkSize(int forceSendFragmentationChunkSize) {
        this.forceSendFragmentationChunkSize = forceSendFragmentationChunkSize;
        return this;
    }

    public HttpQueryTestBuilder withHealthCheckAuthRequired(byte httpHealthCheckAuthType) {
        this.httpHealthCheckAuthType = httpHealthCheckAuthType;
        return this;
    }

    public HttpQueryTestBuilder withHttpServerConfigBuilder(HttpServerConfigurationBuilder serverConfigBuilder) {
        this.serverConfigBuilder = serverConfigBuilder;
        return this;
    }

    public HttpQueryTestBuilder withJitMode(int jitMode) {
        this.jitMode = jitMode;
        return this;
    }

    public HttpQueryTestBuilder withMicrosecondClock(MicrosecondClock clock) {
        this.microsecondClock = clock;
        return this;
    }

    public HttpQueryTestBuilder withNanosClock(NanosecondClock nanosecondClock) {
        this.nanosecondClock = nanosecondClock;
        return this;
    }

    public HttpQueryTestBuilder withQueryEngine(QueryEngine queryEngine) {
        this.queryEngine = queryEngine;
        return this;
    }

    public HttpQueryTestBuilder withQueryFutureUpdateListener(QueryFutureUpdateListener queryFutureUpdateListener) {
        this.queryFutureUpdateListener = queryFutureUpdateListener;
        return this;
    }

    public HttpQueryTestBuilder withQueryMemoryLimitBytes(long queryMemoryLimitBytes) {
        this.queryMemoryLimitBytes = queryMemoryLimitBytes;
        return this;
    }

    public HttpQueryTestBuilder withQueryTimeout(long queryTimeout) {
        this.queryTimeout = queryTimeout;
        return this;
    }

    public HttpQueryTestBuilder withSecurityContext(SecurityContext securityContext) {
        this.securityContext = securityContext;
        return this;
    }

    public HttpQueryTestBuilder withSendBufferSize(int sendBufferSize) {
        this.sendBufferSize = sendBufferSize;
        return this;
    }

    /**
     * The factory of the sockets that the HTTP server accepts connections with, such as
     * one that behaves like the sockets of an encrypted connection.
     */
    public HttpQueryTestBuilder withSocketFactory(SocketFactory socketFactory) {
        this.socketFactory = socketFactory;
        return this;
    }

    public HttpQueryTestBuilder withStaticContentAuthRequired(byte httpStaticContentAuthType) {
        this.httpStaticContentAuthType = httpStaticContentAuthType;
        return this;
    }

    public HttpQueryTestBuilder withTelemetry(boolean telemetry) {
        this.telemetry = telemetry;
        return this;
    }

    public HttpQueryTestBuilder withTempFolder(String temp) {
        this.temp = temp;
        return this;
    }

    public HttpQueryTestBuilder withWorkerCount(int workerCount) {
        this.workerCount = workerCount;
        return this;
    }

    @FunctionalInterface
    public interface HttpClientCode {
        void run(CairoEngine engine, SqlExecutionContext sqlExecutionContext) throws Exception;
    }

    private final class HttpBuilderCairoConfiguration extends DefaultTestCairoConfiguration implements TestExecutionConfig {
        private final AtomicLong copyIdGenerator = new AtomicLong(0);

        private HttpBuilderCairoConfiguration(CharSequence dbRoot) {
            super(dbRoot);
        }

        @Override
        public ColumnReadMode getBatchReadMode() {
            return batchReadMode != null ? batchReadMode : super.getBatchReadMode();
        }

        @Override
        public @NotNull SqlExecutionCircuitBreakerConfiguration getCircuitBreakerConfiguration() {
            return new DefaultSqlExecutionCircuitBreakerConfiguration() {
                @Override
                public @NotNull MillisecondClock getClock() {
                    return circuitBreakerClock != null ? circuitBreakerClock : super.getClock();
                }

                @Override
                public long getQueryTimeout() {
                    return queryTimeout > 0 || queryTimeout == SqlExecutionCircuitBreaker.TIMEOUT_FAIL_ON_FIRST_CHECK
                            ? queryTimeout
                            : super.getQueryTimeout();
                }
            };
        }

        @Override
        public @NotNull LongSupplier getCopyIDSupplier() {
            return copyIdGenerator::getAndIncrement;
        }

        @Override
        public @NotNull FilesFacade getFilesFacade() {
            return filesFacade;
        }

        @Override
        public @NotNull MicrosecondClock getMicrosecondClock() {
            return microsecondClock != null ? microsecondClock : super.getMicrosecondClock();
        }

        @Override
        public long getQueryMemoryLimitBytes() {
            return queryMemoryLimitBytes >= 0 ? queryMemoryLimitBytes : super.getQueryMemoryLimitBytes();
        }

        @Override
        public @Nullable CharSequence getSqlCopyExportRoot() {
            return copyExportRoot != null ? copyExportRoot : super.getSqlCopyExportRoot();
        }

        @Override
        public CharSequence getSqlCopyInputRoot() {
            return copyInputRoot != null ? copyInputRoot : super.getSqlCopyInputRoot();
        }

        @Override
        public int getSqlJitMode() {
            return jitMode;
        }

        @Override
        public QueryEngine getSqlQueryEngine() {
            return queryEngine != null ? queryEngine : super.getSqlQueryEngine();
        }

        @Override
        public long getWriterAsyncCommandBusyWaitTimeout() {
            return startWriterWaitTimeout;
        }

        @Override
        public long getWriterAsyncCommandMaxTimeout() {
            return maxWriterWaitTimeout;
        }

        @Override
        public boolean isBatchReadDirectIoEnabled() {
            if (batchReadMode != null) {
                return batchReadMode == ColumnReadMode.IO && TestExecutionMode.isFixedDirectIo();
            }
            return super.isBatchReadDirectIoEnabled();
        }

        @Override
        public boolean isBatchReadModePinned() {
            return batchReadMode != null;
        }

        @Override
        public boolean isQueryEnginePinned() {
            return queryEngine != null;
        }

        @Override
        public boolean mangleTableDirNames() {
            return false;
        }

        @Override
        public ScanReadMode resolveBatchReadMode() {
            if (batchReadMode != null) {
                final ScanReadMode mode = ScanReadMode.fromConfiguration(this);
                TestExecutionMode.recordActiveReadMode(mode);
                return mode;
            }
            return super.resolveBatchReadMode();
        }
    }

    /**
     * Tells the test thread when every worker has set up its jobs. A worker sets its jobs up in the
     * order the pool received them, so the pool must receive this job last.
     */
    private static class WorkerSetupLatch implements Job, EagerThreadSetup {
        private static final long AWAIT_TIMEOUT_NANOS = TimeUnit.SECONDS.toNanos(60);
        private final SOCountDownLatch latch;

        private WorkerSetupLatch(int workerCount) {
            this.latch = new SOCountDownLatch(workerCount);
        }

        @Override
        public boolean run(@NotNull WorkerContext workerContext) {
            return false;
        }

        @Override
        public void setup() {
            latch.countDown();
        }

        private void await() {
            if (!latch.await(AWAIT_TIMEOUT_NANOS)) {
                Assert.fail("HTTP workers did not set up their jobs [pending=" + latch.getCount() + ']');
            }
        }
    }
}
