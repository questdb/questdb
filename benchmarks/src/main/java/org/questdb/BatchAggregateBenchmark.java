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
 * Batch-engine aggregation and hash partitioning over 4M rows: a keyed GROUP BY of 16 and of 1M keys, a GROUP BY that
 * runs partitioned over a join, a hash join whose build side holds every row, and aggregates that read their computed
 * argument for some rows only: a SAMPLE BY of last() over a computed column and GROUP BY bool_and() over a comparison,
 * whose drivers keep partial states, and over a comparison that can fail, which aggregates on one driver. Each reads
 * every output row.
 */
@State(Scope.Benchmark)
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.MILLISECONDS)
@Warmup(iterations = 3, time = 2)
@Measurement(iterations = 5, time = 2)
@Fork(1)
public class BatchAggregateBenchmark {

    @Param({"4000000"})
    public int rowCount;

    @Param({"GROUP_BY_LOW", "GROUP_BY_HIGH", "PARTITIONED_GROUP_BY", "HASH_JOIN_BUILD", "SAMPLE_BY_LAST_COMPUTED", "GROUP_BY_BOOL_AND",
            "GROUP_BY_BOOL_AND_FALLIBLE"})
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
                .include(BatchAggregateBenchmark.class.getSimpleName())
                .build();
        new Runner(opt).run();
    }

    @Benchmark
    public void run(Blackhole bh) throws SqlException {
        try (RecordCursor cursor = factory.getCursor(ctx)) {
            final Record record = cursor.getRecord();
            while (cursor.hasNext()) {
                bh.consume(record.getLong(1));
            }
        }
    }

    @Setup(Level.Trial)
    public void setUp() throws Exception {
        tempRoot = Files.createTempDirectory("batchaggregatebench-");
        final CairoConfiguration configuration = new DefaultCairoConfiguration(tempRoot.toString());
        engine = new CairoEngine(configuration);
        workerPool = BenchmarkQueryPool.start("batchaggregatebench", workers, engine);
        ctx = new SqlExecutionContextImpl(engine, Math.max(workers, 1))
                .with(configuration.getFactoryProvider().getSecurityContextFactory().getRootContext(), null, null, -1, null);
        compiler = new SqlCompilerImpl(engine);
        engine.execute(
                "CREATE TABLE t AS (SELECT x v, (x % 16)::INT k16, (x * 7_919 % 1_000_000)::INT k1m, (x * 100L)::TIMESTAMP ts"
                        + " FROM long_sequence(" + rowCount + ")) TIMESTAMP(ts) PARTITION BY HOUR",
                ctx
        );
        engine.execute(
                "CREATE TABLE r AS (SELECT x v, (x - 1)::INT k, (x * 100L)::TIMESTAMP ts FROM long_sequence(1_000_000)) TIMESTAMP(ts) PARTITION BY HOUR",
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
            case "GROUP_BY_LOW" -> "SELECT k16, sum(v), count(*) FROM t";
            case "GROUP_BY_HIGH" -> "SELECT k1m, sum(v), count(*) FROM t";
            // the join's rows reach the aggregate, which partitions its groups by key
            case "PARTITIONED_GROUP_BY" ->
                    "SELECT r.k, sum(t.v), count(*) FROM t LEFT JOIN r ON r.k = t.k1m GROUP BY r.k";
            // every row of t builds the hash table that the rows of r probe
            case "HASH_JOIN_BUILD" -> "SELECT count(*), sum(t.v) FROM r JOIN t ON t.k1m = r.k";
            case "SAMPLE_BY_LAST_COMPUTED" ->
                    "SELECT ts, last(p) FROM (SELECT ts, v * k16 p FROM t) SAMPLE BY 1s ALIGN TO FIRST OBSERVATION";
            case "GROUP_BY_BOOL_AND" -> "SELECT k16, count(*), bool_and(v > 0) FROM t";
            // a decimal cast can fail
            case "GROUP_BY_BOOL_AND_FALLIBLE" -> "SELECT k16, count(*), bool_and((v % 100)::DECIMAL(2, 0) > 0m) FROM t";
            default -> throw new IllegalArgumentException(shape);
        };
    }
}
