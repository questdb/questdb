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
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.DefaultCairoConfiguration;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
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
 * The parallel plans of aggregates whose merge depends on the order of their partial states, over 4M rows, on the batch
 * engine and on legacy: keyless floating-point sums and moments, whose drivers keep a state per morsel; keyed ones over
 * a scan, which aggregate on one driver, and over a UNION ALL, whose groups an ordered partitioned aggregation splits by
 * key; and the GROUP BY timestamp_floor() of a SAMPLE BY, whose drivers keep partial states. Each reads every output
 * row.
 */
@State(Scope.Benchmark)
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.MILLISECONDS)
@Warmup(iterations = 3, time = 1)
@Measurement(iterations = 5, time = 1)
@Fork(1)
public class BatchParallelAggregateBenchmark {

    @Param({"BATCH", "LEGACY"})
    public String engineName;

    @Param({"KEYLESS_SUM", "KEYLESS", "KEYLESS_MOMENTS", "KEYED_LOW", "KEYED_HIGH", "KEYED_SYMBOL", "GROUP_BY_1K", "SAMPLE_BY_LONG", "SAMPLE_BY_KEYED",
            "UNION_KEYED_INT", "UNION_KEYED_LONG"})
    public String shape;

    @Param({"1", "4"})
    public int workers;

    private SqlCompilerImpl compiler;
    private SqlExecutionContext ctx;
    private CairoEngine engine;
    private RecordCursorFactory factory;
    private Path tempRoot;
    private WorkerPool workerPool;

    public static void main(String[] args) throws RunnerException {
        Options opt = new OptionsBuilder()
                .include(BatchParallelAggregateBenchmark.class.getSimpleName())
                .build();
        new Runner(opt).run();
    }

    @Benchmark
    public void run(Blackhole bh) throws SqlException {
        try (RecordCursor cursor = factory.getCursor(ctx)) {
            final Record record = cursor.getRecord();
            final RecordMetadata metadata = factory.getMetadata();
            final int columnCount = metadata.getColumnCount();
            while (cursor.hasNext()) {
                for (int i = 0; i < columnCount; i++) {
                    switch (ColumnType.tagOf(metadata.getColumnType(i))) {
                        case ColumnType.DOUBLE -> bh.consume(record.getDouble(i));
                        case ColumnType.INT, ColumnType.SYMBOL -> bh.consume(record.getInt(i));
                        default -> bh.consume(record.getLong(i));
                    }
                }
            }
        }
    }

    @Setup(Level.Trial)
    public void setUp() throws Exception {
        tempRoot = Files.createTempDirectory("batchparallelaggregatebench-");
        final CairoConfiguration configuration = new DefaultCairoConfiguration(tempRoot.toString());
        engine = new CairoEngine(configuration);
        workerPool = BenchmarkQueryPool.start("batchparallelaggregatebench", workers, engine);
        ctx = new SqlExecutionContextImpl(engine, workers)
                .with(configuration.getFactoryProvider().getSecurityContextFactory().getRootContext(), null, null, -1, null);
        compiler = new SqlCompilerImpl(engine);
        engine.execute(
                "CREATE TABLE t AS (SELECT x v, rnd_double() d, (x % 16)::INT k16, (x * 7_919 % 1_000_000)::INT k1m, "
                        + "rnd_symbol(100, 4, 8, 0) s, x % 1_000 k1k, (x * 100L)::TIMESTAMP ts FROM long_sequence(4_000_000)) "
                        + "TIMESTAMP(ts) PARTITION BY HOUR",
                ctx
        );
        ctx.setQueryEngine(QueryEngine.valueOf(engineName));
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
            // gate G3 of the design: a state per morsel, merged in scan order (decision D1)
            case "KEYLESS_SUM" -> "SELECT sum(d) FROM t";
            case "KEYLESS" -> "SELECT sum(d), count(*), min(v), max(v) FROM t";
            case "KEYLESS_MOMENTS" -> "SELECT avg(d), stddev(d), ksum(d) FROM t";
            // over a scan, on one driver behind an ordered gather
            case "KEYED_LOW" -> "SELECT k16, sum(d), count(*), min(v), max(v) FROM t";
            case "KEYED_HIGH" -> "SELECT k1m, sum(d), count(*) FROM t";
            case "KEYED_SYMBOL" -> "SELECT s, avg(d), count(*) FROM t";
            // a GROUP BY of a DOUBLE sum over 1,000 LONG keys, the round's known 4M-row case
            case "GROUP_BY_1K" -> "SELECT k1k, sum(d) FROM t GROUP BY k1k";
            // the GROUP BY timestamp_floor() a SAMPLE BY becomes: partial states, or partitions for avg()
            case "SAMPLE_BY_LONG" -> "SELECT ts, sum(v), max(v), count() FROM t SAMPLE BY 10T";
            case "SAMPLE_BY_KEYED" -> "SELECT ts, k16, avg(d) FROM t SAMPLE BY 1s";
            // ordered partitioned aggregation over the lanes of a UNION ALL: an INT key, which partitioned before, and a
            // LONG key, which aggregated on one driver
            case "UNION_KEYED_INT" ->
                    "SELECT k16, sum(d), count(*) FROM (SELECT * FROM t WHERE v <= 2_000_000 UNION ALL SELECT * FROM t WHERE v > 2_000_000)";
            case "UNION_KEYED_LONG" ->
                    "SELECT k1k, sum(d), count(*) FROM (SELECT * FROM t WHERE v <= 2_000_000 UNION ALL SELECT * FROM t WHERE v > 2_000_000)";
            default -> throw new IllegalArgumentException(shape);
        };
    }
}
