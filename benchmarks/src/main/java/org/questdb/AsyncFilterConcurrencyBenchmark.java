/*******************************************************************************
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

package org.questdb;

import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.DefaultCairoConfiguration;
import io.questdb.cairo.SqlJitMode;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.TextPlanSink;
import io.questdb.mp.WorkerPool;
import io.questdb.mp.WorkerPoolConfiguration;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.mp.WorkerPoolUtils;
import io.questdb.std.Misc;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Group;
import org.openjdk.jmh.annotations.GroupThreads;
import org.openjdk.jmh.annotations.Level;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.TearDown;
import org.openjdk.jmh.annotations.Warmup;
import org.openjdk.jmh.infra.Blackhole;
import org.openjdk.jmh.runner.Runner;
import org.openjdk.jmh.runner.RunnerException;
import org.openjdk.jmh.runner.options.Options;
import org.openjdk.jmh.runner.options.OptionsBuilder;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Comparator;
import java.util.concurrent.TimeUnit;

/**
 * Parallel filters run by several queries at once over one shared worker pool, so that a query owner waiting for its
 * own task finds the shard full of other queries' tasks. shortOnly runs four LIMIT queries at a time; mixed runs three
 * of them beside a full scan that keeps the workers busy. At least four times the threshold in workers selects
 * AdaptiveWorkStealingStrategy: 8 workers at a threshold of 2 run it as 64 workers do at the default of 16, and at 16
 * they run AlwaysWorkStealingStrategy.
 */
@State(Scope.Benchmark)
@BenchmarkMode(Mode.SampleTime)
@OutputTimeUnit(TimeUnit.MICROSECONDS)
@Warmup(iterations = 3, time = 2)
@Measurement(iterations = 5, time = 2)
@Fork(value = 1, jvmArgsAppend = "--add-exports=java.base/jdk.internal.vm=ALL-UNNAMED")
public class AsyncFilterConcurrencyBenchmark {
    @Param({"100000"})
    public int frameRows;
    // legacy runs the reducers on worker threads; fiber runs them on the fibers of a fiber host pool, as the server
    // does by default.
    @Param({"legacy", "fiber"})
    public String poolMode;
    @Param({"10_000_000"})
    public String rowCount;
    @Param({"limit", "negative_limit"})
    public String shortWorkload;
    @Param({"2", "16"})
    public int stealingThreshold;
    @Param({"8"})
    public int workers;
    private DefaultCairoConfiguration configuration;
    private CairoEngine engine;
    private Path root;
    private WorkerPool workerPool;

    public static void main(String[] args) throws RunnerException {
        final Options options = new OptionsBuilder()
                .include(AsyncFilterConcurrencyBenchmark.class.getSimpleName())
                .build();
        new Runner(options).run();
    }

    @Benchmark
    @Group("mixed")
    @GroupThreads(1)
    public void mixedScan(Query query, Blackhole blackhole) throws Exception {
        drain(query.scanFactory, query.context, blackhole);
    }

    @Benchmark
    @Group("mixed")
    @GroupThreads(3)
    public void mixedShort(Query query, Blackhole blackhole) throws Exception {
        drain(query.shortFactory, query.context, blackhole);
    }

    @Setup(Level.Trial)
    public void setUp() throws Exception {
        root = Files.createTempDirectory("async-filter-concurrency-");
        try {
            configuration = new DefaultCairoConfiguration(root.toString()) {
                @Override
                public int getSqlPageFrameMaxRows() {
                    return frameRows;
                }

                @Override
                public int getSqlPageFrameMinRows() {
                    return frameRows;
                }

                @Override
                public int getSqlParallelFilterDispatchLimit() {
                    return workers;
                }

                @Override
                public int getSqlParallelWorkStealingThreshold() {
                    return stealingThreshold;
                }

                @Override
                public boolean isSqlParallelFilterEnabled() {
                    return true;
                }
            };
            engine = new CairoEngine(configuration);
            final WorkerPoolMode workerPoolMode = switch (poolMode) {
                case "legacy" -> WorkerPoolMode.LEGACY;
                case "fiber" -> WorkerPoolMode.FIBER_HOST;
                default -> throw new IllegalArgumentException("unknown pool mode: " + poolMode);
            };
            workerPool = new WorkerPool(new WorkerPoolConfiguration() {
                @Override
                public int getWorkerCount() {
                    return workers;
                }

                @Override
                public WorkerPoolMode getWorkerPoolMode() {
                    return workerPoolMode;
                }
            });
            WorkerPoolUtils.setupQueryJobs(workerPool, engine, true);
            workerPool.start();
            try (SqlExecutionContextImpl context = newContext()) {
                engine.execute("CREATE TABLE t AS (SELECT timestamp_sequence('2024-01-01', 1_000L) ts, x v, (x % 31)::DOUBLE d"
                        + " FROM long_sequence(" + rowCount + ")) TIMESTAMP(ts) PARTITION BY DAY", context);
            }
        } catch (Throwable th) {
            try {
                tearDown();
            } catch (Throwable cleanupFailure) {
                th.addSuppressed(cleanupFailure);
            }
            throw th;
        }
    }

    @Benchmark
    @Group("shortOnly")
    @GroupThreads(4)
    public void shortOnly(Query query, Blackhole blackhole) throws Exception {
        drain(query.shortFactory, query.context, blackhole);
    }

    @TearDown(Level.Trial)
    public void tearDown() throws Exception {
        if (workerPool != null) {
            workerPool.halt();
            workerPool = null;
        }
        engine = Misc.free(engine);
        if (root != null) {
            try (var paths = Files.walk(root)) {
                for (Path path : paths.sorted(Comparator.reverseOrder()).toList()) {
                    Files.deleteIfExists(path);
                }
            }
            root = null;
        }
    }

    private static void drain(RecordCursorFactory factory, SqlExecutionContextImpl context, Blackhole blackhole) throws Exception {
        try (RecordCursor cursor = factory.getCursor(context)) {
            final Record record = cursor.getRecord();
            while (cursor.hasNext()) {
                blackhole.consume(record.getTimestamp(0));
                blackhole.consume(record.getLong(1));
                blackhole.consume(record.getDouble(2));
            }
        }
    }

    private SqlExecutionContextImpl newContext() {
        final SqlExecutionContextImpl context = new SqlExecutionContextImpl(engine, workers)
                .with(configuration.getFactoryProvider().getSecurityContextFactory().getRootContext());
        context.setJitMode(SqlJitMode.JIT_MODE_ENABLED);
        return context;
    }

    // Each benchmark thread is a connection of its own: a context and a compiled factory per query.
    @State(Scope.Thread)
    public static class Query {
        private SqlCompiler compiler;
        private SqlExecutionContextImpl context;
        private RecordCursorFactory scanFactory;
        private RecordCursorFactory shortFactory;

        @Setup(Level.Trial)
        public void setUp(AsyncFilterConcurrencyBenchmark benchmark) throws Exception {
            try {
                context = benchmark.newContext();
                compiler = benchmark.engine.getSqlCompiler();
                // d cycles through 0 to 30, so the filter keeps about one row in ten.
                final String filter = "SELECT ts, v, d FROM t WHERE d < 3";
                final String limit = switch (benchmark.shortWorkload) {
                    case "limit" -> " LIMIT 10";
                    case "negative_limit" -> " LIMIT -10";
                    default -> throw new IllegalArgumentException("unknown workload: " + benchmark.shortWorkload);
                };
                shortFactory = compile(filter + limit);
                scanFactory = compile(filter);
            } catch (Throwable th) {
                try {
                    tearDown();
                } catch (Throwable cleanupFailure) {
                    th.addSuppressed(cleanupFailure);
                }
                throw th;
            }
        }

        @TearDown(Level.Trial)
        public void tearDown() {
            shortFactory = Misc.free(shortFactory);
            scanFactory = Misc.free(scanFactory);
            compiler = Misc.free(compiler);
            context = Misc.free(context);
        }

        private RecordCursorFactory compile(String sql) throws Exception {
            final RecordCursorFactory factory = compiler.compile(sql, context).getRecordCursorFactory();
            final TextPlanSink plan = new TextPlanSink();
            plan.of(factory, context);
            for (int i = 1; i <= plan.getLineCount(); i++) {
                if (plan.getLine(i).toString().trim().startsWith("Async JIT Filter")) {
                    return factory;
                }
            }
            Misc.free(factory);
            throw new IllegalStateException("expected Async JIT Filter: " + sql);
        }
    }
}
