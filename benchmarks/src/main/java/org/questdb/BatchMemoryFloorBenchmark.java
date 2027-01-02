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
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.mp.WorkerPool;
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
 * Batch-engine queries whose batches a per-query memory limit sizes: a scan with a narrow computed column, a
 * projection of a computed 1 KiB VARCHAR payload, the same payload under a filter that keeps about half the rows, and
 * a parallel keyed GROUP BY; and the sorts whose retained rows a limit bounds: a full sort of native columns, a full
 * sort of the computed 1 KiB payload, a Top K that keeps every row but two, a Top K of 100 rows and a Top K of 100
 * rows of the payload, and the full sort of native columns over Parquet partitions. Each runs without a limit, the server
 * default, and under a tight one, and reads every column of every output row.
 */
@State(Scope.Benchmark)
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.MILLISECONDS)
@Warmup(iterations = 3)
@Measurement(iterations = 5)
@Fork(1)
public class BatchMemoryFloorBenchmark {

    @Param({"0", "33554432"})
    public long limit;

    @Param({"400000"})
    public int rowCount;

    @Param({"NARROW_SCAN", "WIDE_PROJECTION", "WIDE_FILTER", "PARALLEL_GROUP_BY", "SORT", "SORT_PARQUET", "WIDE_SORT", "TOP_K_ALL", "TOP_K", "WIDE_TOP_K", "BLOCK_COPY"})
    public String shape;

    @Param({"4"})
    public int workers;

    private SqlCompilerImpl compiler;
    private SqlExecutionContext ctx;
    private CairoEngine engine;
    private RecordCursorFactory factory;
    private Path tempRoot;
    private WorkerPool workerPool;

    public static void main(String[] args) throws RunnerException {
        Options opt = new OptionsBuilder()
                .include(BatchMemoryFloorBenchmark.class.getSimpleName())
                .build();
        new Runner(opt).run();
    }

    @Benchmark
    public void run(Blackhole bh) throws SqlException {
        try (RecordCursor cursor = factory.getCursor(ctx)) {
            final Record record = cursor.getRecord();
            final boolean isWide = shape.startsWith("WIDE");
            while (cursor.hasNext()) {
                bh.consume(record.getLong(0));
                if (isWide) {
                    bh.consume(record.getVarcharA(1).size());
                } else {
                    bh.consume(record.getLong(1));
                }
            }
        }
    }

    @Setup(Level.Trial)
    public void setUp() throws Exception {
        tempRoot = Files.createTempDirectory("batchmemoryfloorbench-");
        final long queryLimit = limit;
        final CairoConfiguration configuration = new DefaultCairoConfiguration(tempRoot.toString()) {
            @Override
            public long getQueryMemoryLimitBytes() {
                return queryLimit;
            }
        };
        engine = new CairoEngine(configuration);
        workerPool = BenchmarkQueryPool.start("batchmemoryfloorbench", workers, engine);
        ctx = new SqlExecutionContextImpl(engine, Math.max(workers, 1))
                .with(configuration.getFactoryProvider().getSecurityContextFactory().getRootContext(), null, null, -1, null);
        compiler = new SqlCompilerImpl(engine);
        engine.execute(
                "CREATE TABLE t AS (SELECT x id, rnd_long() r, (x % 1_000)::INT k, (x * 100_000L)::TIMESTAMP ts"
                        + " FROM long_sequence(" + rowCount + ")) TIMESTAMP(ts) PARTITION BY HOUR",
                ctx
        );
        if (shape.endsWith("_PARQUET")) {
            engine.execute("ALTER TABLE t CONVERT PARTITION TO PARQUET WHERE ts >= 0", ctx);
        }
        if (shape.equals("BLOCK_COPY")) {
            engine.execute("CREATE TABLE b AS (SELECT x y FROM long_sequence(300_000))", ctx);
        }
        ctx.setQueryEngine(QueryEngine.BATCH);
        factory = compiler.compile(sql(), ctx).getRecordCursorFactory();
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
        if (tempRoot != null && Files.exists(tempRoot)) {
            try (Stream<Path> stream = Files.walk(tempRoot)) {
                stream.sorted(Comparator.reverseOrder()).forEach(path -> {
                    try {
                        Files.deleteIfExists(path);
                    } catch (Exception ignore) {
                        // best effort
                    }
                });
            }
        }
    }

    private String sql() {
        return switch (shape) {
            case "NARROW_SCAN" -> "SELECT id, r + 1 r FROM t";
            case "WIDE_PROJECTION" -> "SELECT id, rpad(id::VARCHAR, 1024, 'p')::VARCHAR p FROM t";
            case "WIDE_FILTER" -> "SELECT id, rpad(id::VARCHAR, 1024, 'p')::VARCHAR p FROM t WHERE r > 0";
            case "PARALLEL_GROUP_BY" -> "SELECT k::LONG k, sum(r) s FROM t GROUP BY k";
            case "SORT", "SORT_PARQUET" -> "SELECT id, r FROM t ORDER BY r";
            case "WIDE_SORT" -> "SELECT id, rpad(id::VARCHAR, 1024, 'p')::VARCHAR p FROM t ORDER BY r";
            case "TOP_K_ALL" -> "SELECT id, r FROM t ORDER BY r LIMIT 1, -1";
            case "TOP_K" -> "SELECT id, r FROM t ORDER BY r LIMIT 100";
            case "WIDE_TOP_K" -> "SELECT id, rpad(id::VARCHAR, 1024, 'p')::VARCHAR p FROM t ORDER BY r LIMIT 100";
            // a block join over a copy of 300_000 computed LONGs, which a limit of a few MiB replays
            case "BLOCK_COPY" ->
                    "SELECT t.id, c.y FROM (SELECT * FROM t WHERE id <= 400) t JOIN (SELECT y + 0 y FROM b) c ON c.y > 300_000 - t.id % 50";
            default -> throw new IllegalArgumentException(shape);
        };
    }
}
