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
 * Batch-engine reads with four workers that decode Parquet in windows or keep the rows a join pairs as locators: a
 * forward and a backward scan of a Parquet day, an index read of a key of one row in eight of a Parquet day, a filter
 * that keeps three rows in four of a Parquet day and one that keeps a row in 64, which read their column first and
 * decode the payload of the rows they keep, the key of seven rows in eight of a native day, which the index scan reads
 * as a filter of the frames, and an ASOF JOIN on 1_000 keys whose slave rows carry a VARCHAR payload of 1 KB. Each reads a fixed-size and a VARCHAR column of every
 * output row. The memory limit decides the decode window: without a limit a window takes a frame of up to 8 MiB, under
 * 64 MiB a window takes about 1 MiB.
 */
@State(Scope.Benchmark)
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.MILLISECONDS)
@Warmup(iterations = 3, time = 2)
@Measurement(iterations = 5, time = 2)
@Fork(1)
public class BatchStorageWindowBenchmark {
    private static final int ROWS = 2_000_000;

    @Param({"0", "67108864"})
    public long memoryLimit;

    @Param({"FORWARD_SCAN", "BACKWARD_SCAN", "INDEX_READ", "FILTERED_SCAN", "SPARSE_FILTERED_SCAN", "KEY_FILTER_NATIVE", "ASOF_WIDE", "SPLICE", "SPLICE_KEYED", "SPLICE_KEYED_PARQUET",
            "HORIZON_SWEEP", "HORIZON_SWEEP_PARQUET", "ASOF_SWEEP"})
    public String shape;

    private SqlCompilerImpl compiler;
    private SqlExecutionContextImpl context;
    private CairoEngine engine;
    private RecordCursorFactory factory;
    private Path root;
    private WorkerPool workerPool;

    public static void main(String[] args) throws RunnerException {
        final Options options = new OptionsBuilder()
                .include(BatchStorageWindowBenchmark.class.getSimpleName())
                .build();
        new Runner(options).run();
    }

    @Setup(Level.Trial)
    public void setUp() throws Exception {
        root = Files.createTempDirectory("batch-storage-window-bench-");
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
                return "batch-storage-window-bench";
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
        final String sql;
        if ("ASOF_WIDE".equals(shape)) {
            engine.execute("CREATE TABLE m AS (SELECT x id, ('k' || (x % 1_000))::SYMBOL k, timestamp_sequence('1970-01-01', 100_000) ts "
                    + "FROM long_sequence(500_000)) TIMESTAMP(ts) PARTITION BY DAY", context);
            engine.execute("CREATE TABLE s AS (SELECT x id, ('k' || (x % 1_000))::SYMBOL k, rpad(x::VARCHAR, 1_000, 'q')::VARCHAR q, "
                    + "timestamp_sequence('1970-01-01', 1_000_000) ts FROM long_sequence(50_000)) TIMESTAMP(ts) PARTITION BY DAY", context);
            sql = "SELECT m.id, s.id, s.q FROM m ASOF JOIN s ON (k)";
        } else if (shape.startsWith("SPLICE") || shape.endsWith("SWEEP") || shape.endsWith("SWEEP_PARQUET")) {
            // the joins that keep the latest rows of their inputs: 1,000 keys, timestamps that interleave
            engine.execute("CREATE TABLE m AS (SELECT x id, ('k' || (x % 1_000))::SYMBOL k, timestamp_sequence('1970-01-01', 100_000) ts "
                    + "FROM long_sequence(500_000)) TIMESTAMP(ts) PARTITION BY HOUR", context);
            engine.execute("CREATE TABLE s AS (SELECT x id, ('k' || (x % 1_000))::SYMBOL k, rpad(x::VARCHAR, 64, 'q')::VARCHAR q, "
                    + "timestamp_sequence('1970-01-01', 250_000) ts FROM long_sequence(200_000)) TIMESTAMP(ts) PARTITION BY HOUR", context);
            if (shape.endsWith("_PARQUET")) {
                engine.execute("ALTER TABLE m CONVERT PARTITION TO PARQUET WHERE ts >= 0", context);
                engine.execute("ALTER TABLE s CONVERT PARTITION TO PARQUET WHERE ts >= 0", context);
            }
            sql = switch (shape) {
                case "SPLICE" -> "SELECT m.id, s.id, s.q FROM m SPLICE JOIN s";
                case "SPLICE_KEYED", "SPLICE_KEYED_PARQUET" -> "SELECT m.id, s.id, s.q FROM m SPLICE JOIN s ON (k)";
                // a filter on the master keeps the HORIZON JOIN on one driver, and one on the joined rows the ASOF sweep
                case "HORIZON_SWEEP", "HORIZON_SWEEP_PARQUET" ->
                        "SELECT m.id, h.offset, s.q FROM (m WHERE id > 0) m HORIZON JOIN s ON (k) LIST (-1s, 0s, 1s) AS h";
                default -> "SELECT m.id, s.id, s.q FROM m ASOF JOIN s ON (k) WHERE s.id IS NULL OR s.id > 0";
            };
        } else {
            engine.execute("CREATE TABLE t AS (SELECT x, x * 0.5 d, rpad(x::VARCHAR, 32, '.')::VARCHAR v, "
                    + "CASE WHEN x % 8 = 0 THEN 'a' ELSE 'b' END::SYMBOL s, timestamp_sequence('1970-01-01', 40_000) ts "
                    + "FROM long_sequence(" + ROWS + ")), INDEX(s) TIMESTAMP(ts) PARTITION BY DAY", context);
            engine.execute("INSERT INTO t (x, s, ts) VALUES (0, 'b', '1970-01-02')", context);
            if (!shape.endsWith("_NATIVE")) {
                engine.execute("ALTER TABLE t CONVERT PARTITION TO PARQUET LIST '1970-01-01'", context);
            }
            sql = switch (shape) {
                case "FORWARD_SCAN" -> "SELECT x, d, v FROM t";
                case "BACKWARD_SCAN" -> "SELECT x, d, v FROM t ORDER BY ts DESC";
                case "FILTERED_SCAN" -> "SELECT x, d, v FROM t WHERE x % 4 != 0";
                case "SPARSE_FILTERED_SCAN" -> "SELECT x, d, v FROM t WHERE x % 64 = 0";
                case "KEY_FILTER_NATIVE" -> "SELECT x, d, v FROM t WHERE s = 'b'";
                default -> "SELECT x, d, v FROM t WHERE s = 'a'";
            };
        }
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

    @Benchmark
    public void total(Blackhole blackhole) throws SqlException {
        try (RecordCursor cursor = factory.getCursor(context)) {
            final Record record = cursor.getRecord();
            long rows = 0;
            while (cursor.hasNext()) {
                blackhole.consume(record.getLong(0));
                final Utf8Sequence value = record.getVarcharA(2);
                blackhole.consume(value != null ? value.size() : -1);
                rows++;
            }
            blackhole.consume(rows);
        }
    }
}
