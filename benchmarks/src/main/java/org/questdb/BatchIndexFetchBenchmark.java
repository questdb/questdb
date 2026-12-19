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
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.mp.WorkerPool;
import io.questdb.mp.WorkerPoolConfiguration;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.mp.WorkerPoolUtils;
import io.questdb.std.Misc;
import io.questdb.std.str.Utf8Sequence;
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
 * A batch-engine index read in key order with four workers: half the keys of a day of 2M rows, in row groups of
 * 100_000 rows, 2 keys of 4 or 32 of 64. Over a Parquet partition the index read defers the rows it selects in each
 * row group, and a fetch decodes their columns in key order while the read passes over the frames again for each key;
 * over a native partition, the control, the read delivers the rows itself. Each output row reads a fixed-size and a
 * VARCHAR column.
 */
@State(Scope.Benchmark)
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.MILLISECONDS)
@Warmup(iterations = 3, time = 2)
@Measurement(iterations = 5, time = 2)
@Fork(1)
public class BatchIndexFetchBenchmark {
    private static final int ROWS = 2_000_000;
    private static final int ROW_GROUP_ROWS = 100_000;

    @Param({"2", "32"})
    public int keys;
    @Param({"PARQUET", "NATIVE"})
    public String storage;

    private SqlCompilerImpl compiler;
    private SqlExecutionContextImpl context;
    private CairoEngine engine;
    private RecordCursorFactory factory;
    private Path root;
    private WorkerPool workerPool;

    public static void main(String[] args) throws RunnerException {
        final Options options = new OptionsBuilder()
                .include(BatchIndexFetchBenchmark.class.getSimpleName())
                .build();
        new Runner(options).run();
    }

    @Benchmark
    public void indexReadInKeyOrder(Blackhole blackhole) throws Exception {
        try (RecordCursor cursor = factory.getCursor(context)) {
            final Record record = cursor.getRecord();
            long sum = 0;
            int bytes = 0;
            while (cursor.hasNext()) {
                sum += record.getLong(0);
                final Utf8Sequence v = record.getVarcharA(1);
                bytes += v != null ? v.size() : 0;
            }
            blackhole.consume(sum);
            blackhole.consume(bytes);
        }
    }

    @Setup(Level.Trial)
    public void setUp() throws Exception {
        root = Files.createTempDirectory("batch-index-fetch-bench-");
        final CairoConfiguration configuration = new DefaultCairoConfiguration(root.toString()) {
            @Override
            public int getPartitionEncoderParquetRowGroupSize() {
                return ROW_GROUP_ROWS;
            }
        };
        engine = new CairoEngine(configuration);
        final int workers = 4;
        workerPool = new WorkerPool(new WorkerPoolConfiguration() {
            @Override
            public String getPoolName() {
                return "batch-index-fetch-bench";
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
        engine.execute("CREATE TABLE t AS (SELECT x, rpad(x::VARCHAR, 32, '.')::VARCHAR v, "
                + "('k' || (x % " + 2 * keys + "))::SYMBOL s, timestamp_sequence('1970-01-01', 43_200) ts "
                + "FROM long_sequence(" + ROWS + ")), INDEX(s) TIMESTAMP(ts) PARTITION BY DAY", context);
        engine.execute("INSERT INTO t (x, s, ts) VALUES (0, 'k0', '1970-01-02')", context);
        if ("PARQUET".equals(storage)) {
            engine.execute("ALTER TABLE t CONVERT PARTITION TO PARQUET LIST '1970-01-01'", context);
        }
        // an index read of one day reads in key order
        final StringBuilder selected = new StringBuilder();
        for (int key = 1; key < 2 * keys; key += 2) {
            selected.append(key > 1 ? ", " : "").append("'k").append(key).append('\'');
        }
        final String sql = "SELECT x, v FROM t WHERE s IN (" + selected + ") AND ts IN '1970-01-01' ORDER BY s, ts";
        context.setQueryEngine(QueryEngine.BATCH);
        factory = compiler.compile(sql, context).getRecordCursorFactory();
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
}
