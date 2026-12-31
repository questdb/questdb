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

package org.questdb;

import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.DefaultCairoConfiguration;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.TextPlanSink;
import io.questdb.mp.WorkerPool;
import io.questdb.mp.WorkerPoolConfiguration;
import io.questdb.mp.WorkerPoolUtils;
import io.questdb.std.Misc;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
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
 * LATEST ON over a VARCHAR key, the serial scan against the parallel one: the latest row of every order of an order
 * blotter, over a quarter of a day, a day and three days. Every day holds 2M events of 200K orders.
 */
@State(Scope.Benchmark)
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.MILLISECONDS)
@Warmup(iterations = 3, time = 1)
@Measurement(iterations = 5, time = 1)
@Fork(value = 1, jvmArgsAppend = "--add-exports=java.base/jdk.internal.vm=ALL-UNNAMED")
public class ParallelLatestByBenchmark {
    @Param({"none", "filter"})
    public String filter;
    @Param({"serial", "parallel"})
    public String mode;
    @Param({"6h", "1d", "3d"})
    public String range;
    @Param({"2", "8"})
    public int workers;
    private SqlCompiler compiler;
    private SqlExecutionContextImpl context;
    private CairoEngine engine;
    private RecordCursorFactory factory;
    private Path root;
    private WorkerPool workerPool;

    public static void main(String[] args) throws RunnerException {
        final Options options = new OptionsBuilder()
                .include(ParallelLatestByBenchmark.class.getSimpleName())
                .build();
        new Runner(options).run();
    }

    @Benchmark
    public void latestBy(Blackhole blackhole) throws Exception {
        try (RecordCursor cursor = factory.getCursor(context)) {
            final Record record = cursor.getRecord();
            while (cursor.hasNext()) {
                blackhole.consume(record.getTimestamp(0));
                blackhole.consume(record.getVarcharA(1));
                blackhole.consume(record.getDouble(2));
            }
        }
    }

    @Setup
    public void setUp() throws Exception {
        root = Files.createTempDirectory("parallel-latest-by-");
        try {
            // Match PropServerConfiguration's production map and sharding defaults so the VARCHAR key exercises
            // UnorderedVarcharMap and production shard thresholds rather than DefaultCairoConfiguration's test-small ones.
            final DefaultCairoConfiguration configuration = new DefaultCairoConfiguration(root.toString()) {
                @Override
                public int getGroupByShardingThreshold() {
                    return 10_000;
                }

                @Override
                public long getSqlSmallMapPageSize() {
                    return 32 * 1024;
                }

                @Override
                public int getSqlUnorderedMapMaxEntrySize() {
                    return 32;
                }
            };
            engine = new CairoEngine(configuration);
            workerPool = new WorkerPool(new WorkerPoolConfiguration() {
                @Override
                public int getWorkerCount() {
                    return workers;
                }
            });
            WorkerPoolUtils.setupQueryJobs(workerPool, engine, true);
            workerPool.start();
            context = new SqlExecutionContextImpl(engine, workers)
                    .with(configuration.getFactoryProvider().getSecurityContextFactory().getRootContext());
            context.setParallelLatestByEnabled("parallel".equals(mode));
            compiler = engine.getSqlCompiler();
            // An event every 43.2 ms makes 2M a day; every 10 consecutive events belong to one order.
            engine.execute("CREATE TABLE orders AS (SELECT timestamp_sequence('2024-01-01', 43_200L) ts,"
                    + " ('ORD-' || (x / 10))::VARCHAR order_id, rnd_double() * 100 price, rnd_long(1, 1_000, 0) qty"
                    + " FROM long_sequence(6_000_000)) TIMESTAMP(ts) PARTITION BY DAY", context);
            final String interval = switch (range) {
                case "6h" -> "ts >= '2024-01-03' AND ts < '2024-01-03T06:00'";
                case "1d" -> "ts >= '2024-01-03' AND ts < '2024-01-04'";
                case "3d" -> "ts >= '2024-01-01' AND ts < '2024-01-04'";
                default -> throw new IllegalArgumentException("unknown range: " + range);
            };
            final String where = switch (filter) {
                case "none" -> interval;
                // keeps half of the events
                case "filter" -> interval + " AND qty > 500";
                default -> throw new IllegalArgumentException("unknown filter: " + filter);
            };
            factory = compiler.compile("SELECT ts, order_id, price FROM orders WHERE " + where
                    + " LATEST ON ts PARTITION BY order_id", context).getRecordCursorFactory();
            final TextPlanSink plan = new TextPlanSink();
            plan.of(factory, context);
            final String expected = "parallel".equals(mode) ? "Latest By" : "LatestByAllFiltered";
            boolean isExpectedPlan = false;
            for (int i = 1; i <= plan.getLineCount(); i++) {
                isExpectedPlan |= plan.getLine(i).toString().contains(expected);
            }
            if (!isExpectedPlan) {
                throw new IllegalStateException("expected " + expected);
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

    @TearDown
    public void tearDown() throws Exception {
        if (workerPool != null) {
            workerPool.halt();
            workerPool = null;
        }
        factory = Misc.free(factory);
        compiler = Misc.free(compiler);
        context = Misc.free(context);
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
}
