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

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.DefaultCairoConfiguration;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompilerImpl;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.mp.WorkerPool;
import io.questdb.mp.WorkerPoolConfiguration;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.mp.WorkerPoolUtils;
import io.questdb.std.Misc;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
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
import java.util.stream.Stream;

/**
 * Scans of a Parquet partition on the batch engine with four workers: every row (dense), or one row in 10_000 through
 * a filter that reads its column first (sparse). {@code firstBatch} measures the time to the first row, {@code total}
 * the time to read every row. The memory limit decides the decode window: without a limit a window takes a frame of
 * up to 8 MiB, under 32 MiB a window takes a few hundred KiB.
 */
@State(Scope.Benchmark)
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.MILLISECONDS)
@Warmup(iterations = 3, time = 2)
@Measurement(iterations = 5, time = 2)
@Fork(1)
public class ParquetDecodeWindowScanBenchmark {
    private static final int ROWS = 2_000_000;

    @Param({"0", "33554432"})
    public long memoryLimit;

    @Param({"dense", "sparse"})
    public String shape;

    private SqlCompilerImpl compiler;
    private SqlExecutionContextImpl context;
    private CairoEngine engine;
    private RecordCursorFactory factory;
    private Path root;
    private WorkerPool workerPool;

    public static void main(String[] args) throws RunnerException {
        final Options options = new OptionsBuilder()
                .include(ParquetDecodeWindowScanBenchmark.class.getSimpleName())
                .build();
        new Runner(options).run();
    }

    @Benchmark
    public long firstBatch() throws SqlException {
        try (RecordCursor cursor = factory.getCursor(context)) {
            return cursor.hasNext() ? cursor.getRecord().getLong(0) : -1;
        }
    }

    @Setup(Level.Trial)
    public void setUp() throws Exception {
        root = Files.createTempDirectory("parquet-decode-window-bench-");
        final long limit = memoryLimit;
        final CairoConfiguration configuration = new DefaultCairoConfiguration(root.toString()) {
            @Override
            public long getQueryMemoryLimitBytes() {
                return limit;
            }
        };
        engine = new CairoEngine(configuration);
        final int workers = 4;
        workerPool = new WorkerPool(new WorkerPoolConfiguration() {
            @Override
            public String getPoolName() {
                return "parquet-decode-window-bench";
            }

            @Override
            public int getWorkerCount() {
                return workers;
            }

            @Override
            public WorkerPoolMode getWorkerPoolMode() {
                return WorkerPoolMode.FIBER_HOST;
            }
        });
        WorkerPoolUtils.setupQueryJobs(workerPool, engine, true);
        workerPool.start();
        context = new SqlExecutionContextImpl(engine, workers).with(
                configuration.getFactoryProvider().getSecurityContextFactory().getRootContext(),
                null,
                null
        );
        compiler = new SqlCompilerImpl(engine);
        engine.execute("CREATE TABLE t AS (SELECT x, x * 0.5 d, rpad(x::VARCHAR, 32, '.')::VARCHAR v, "
                + "timestamp_sequence('1970-01-01', 40_000) ts FROM long_sequence(" + ROWS + ")) TIMESTAMP(ts) PARTITION BY DAY", context);
        engine.execute("INSERT INTO t (x, ts) VALUES (0, '1970-01-02')", context);
        engine.execute("ALTER TABLE t CONVERT PARTITION TO PARQUET LIST '1970-01-01'", context);
        context.setQueryEngine(QueryEngine.BATCH);
        factory = compiler.compile("dense".equals(shape) ? "SELECT x, d, v FROM t" : "SELECT x, d, v FROM t WHERE x % 10_000 = 1", context)
                .getRecordCursorFactory();
    }

    @TearDown(Level.Trial)
    public void tearDown() throws Exception {
        factory = Misc.free(factory);
        compiler = Misc.free(compiler);
        if (workerPool != null) {
            workerPool.halt();
            workerPool = null;
        }
        engine = Misc.free(engine);
        try (Stream<Path> paths = Files.walk(root)) {
            paths.sorted(Comparator.reverseOrder()).forEach(path -> path.toFile().delete());
        }
    }

    @Benchmark
    public void total(Blackhole blackhole) throws SqlException {
        try (RecordCursor cursor = factory.getCursor(context)) {
            final Record record = cursor.getRecord();
            long rows = 0;
            while (cursor.hasNext()) {
                blackhole.consume(record.getLong(0));
                rows++;
            }
            blackhole.consume(rows);
        }
    }
}
