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
 * Batch-engine sorts of rows whose columns a stage before the sort computes, so the sort reads them from that stage's
 * buffers: a full sort and a Top K of a wide VARCHAR payload, and a full sort of narrow rows; and a full sort of narrow
 * rows of the table's pages. Each reads every column of every output row.
 */
@State(Scope.Benchmark)
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.MILLISECONDS)
@Warmup(iterations = 3)
@Measurement(iterations = 5)
@Fork(1)
public class BatchSortLocatorBenchmark {

    @Param({"500000"})
    public int rowCount;

    @Param({"WIDE_SORT", "WIDE_TOP_K", "NARROW_SORT", "NARROW_SCAN_SORT"})
    public String shape;

    @Param({"0", "4"})
    public int workers;

    private SqlCompilerImpl compiler;
    private SqlExecutionContext ctx;
    private CairoEngine engine;
    private RecordCursorFactory factory;
    private Path tempRoot;
    private WorkerPool workerPool;

    public static void main(String[] args) throws RunnerException {
        Options opt = new OptionsBuilder()
                .include(BatchSortLocatorBenchmark.class.getSimpleName())
                .build();
        new Runner(opt).run();
    }

    @Benchmark
    public void run(Blackhole bh) throws SqlException {
        try (RecordCursor cursor = factory.getCursor(ctx)) {
            final Record record = cursor.getRecord();
            final boolean isWide = !shape.startsWith("NARROW");
            while (cursor.hasNext()) {
                bh.consume(record.getLong(0));
                bh.consume(record.getLong(1));
                if (isWide) {
                    bh.consume(record.getVarcharA(2).size());
                }
            }
        }
    }

    @Setup(Level.Trial)
    public void setUp() throws Exception {
        tempRoot = Files.createTempDirectory("batchsortlocatorbench-");
        final CairoConfiguration configuration = new DefaultCairoConfiguration(tempRoot.toString());
        engine = new CairoEngine(configuration);
        workerPool = BenchmarkQueryPool.start("batchsortlocatorbench", workers, engine);
        ctx = new SqlExecutionContextImpl(engine, Math.max(workers, 1))
                .with(configuration.getFactoryProvider().getSecurityContextFactory().getRootContext(), null, null, -1, null);
        compiler = new SqlCompilerImpl(engine);
        engine.execute(
                "CREATE TABLE t AS (SELECT x id, rnd_long() r, rnd_varchar(200, 600, 0) payload, (x * 100_000L)::TIMESTAMP ts"
                        + " FROM long_sequence(" + rowCount + ")) TIMESTAMP(ts) PARTITION BY HOUR",
                ctx
        );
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
            case "WIDE_SORT" -> "SELECT id, r, (payload || '')::VARCHAR p FROM t ORDER BY r";
            case "WIDE_TOP_K" -> "SELECT id, r, (payload || '')::VARCHAR p FROM t ORDER BY r LIMIT 100";
            case "NARROW_SORT" -> "SELECT id, r + 1 r FROM t ORDER BY r";
            case "NARROW_SCAN_SORT" -> "SELECT id, r FROM t ORDER BY r";
            default -> throw new IllegalArgumentException(shape);
        };
    }
}
