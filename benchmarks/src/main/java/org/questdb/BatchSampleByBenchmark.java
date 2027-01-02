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
 * Batch-engine SAMPLE BY and WINDOW JOIN over 4M rows, a row every 100 microseconds: keyless SAMPLE BY over buckets of
 * 10,000 rows and of 10 rows, keyed by 16 keys, with FILL(PREV), FILL(LINEAR) and a keyed FILL(PREV), and a WINDOW JOIN
 * of 40,000 master rows over windows of about 100 rows, unfiltered, filtered and keyed by a SYMBOL; and, as the floor
 * of a keyless SAMPLE BY, the same aggregates over every row without a key. Each reads every output row.
 */
@State(Scope.Benchmark)
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.MILLISECONDS)
@Warmup(iterations = 3, time = 2)
@Measurement(iterations = 5, time = 2)
@Fork(1)
public class BatchSampleByBenchmark {

    @Param({"4000000"})
    public int rowCount;

    @Param({"SB_KEYLESS", "SB_KEYLESS_SMALL", "SB_KEYED", "SB_FILL_PREV", "SB_FILL_LINEAR", "SB_KEYED_FILL_PREV", "WJ", "WJ_FILTERED", "WJ_KEYED",
            "GB_KEYLESS"})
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
                .include(BatchSampleByBenchmark.class.getSimpleName())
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
        tempRoot = Files.createTempDirectory("batchsamplebybench-");
        final CairoConfiguration configuration = new DefaultCairoConfiguration(tempRoot.toString());
        engine = new CairoEngine(configuration);
        workerPool = BenchmarkQueryPool.start("batchsamplebybench", workers, engine);
        ctx = new SqlExecutionContextImpl(engine, Math.max(workers, 1))
                .with(configuration.getFactoryProvider().getSecurityContextFactory().getRootContext(), null, null, -1, null);
        compiler = new SqlCompilerImpl(engine);
        engine.execute(
                "CREATE TABLE t AS (SELECT x v, rnd_double() d, (x % 16)::INT k16, ('k' || (x % 16))::SYMBOL ks, (x * 100L)::TIMESTAMP ts"
                        + " FROM long_sequence(" + rowCount + ")) TIMESTAMP(ts) PARTITION BY HOUR",
                ctx
        );
        engine.execute(
                "CREATE TABLE m AS (SELECT x id, ('k' || (x % 16))::SYMBOL ks, (x * 10_000L)::TIMESTAMP ts FROM long_sequence(" + rowCount / 100
                        + ")) TIMESTAMP(ts) PARTITION BY HOUR",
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
            case "SB_KEYLESS" ->
                    "SELECT ts, count(), sum(v), avg(d), min(v), max(d) FROM t SAMPLE BY 1s ALIGN TO FIRST OBSERVATION";
            case "SB_KEYLESS_SMALL" ->
                    "SELECT ts, count(), sum(v), avg(d), min(v), max(d) FROM t SAMPLE BY 1T ALIGN TO FIRST OBSERVATION";
            case "SB_KEYED" -> "SELECT ts, k16, count(), sum(v), avg(d) FROM t SAMPLE BY 1s ALIGN TO FIRST OBSERVATION";
            case "SB_FILL_PREV" ->
                    "SELECT ts, sum(v), avg(d) FROM t SAMPLE BY 10T FILL(PREV) ALIGN TO FIRST OBSERVATION";
            case "SB_FILL_LINEAR" -> "SELECT ts, sum(v), avg(d) FROM t SAMPLE BY 10T FILL(LINEAR)";
            case "SB_KEYED_FILL_PREV" ->
                    "SELECT ts, k16, sum(v) FROM t SAMPLE BY 100T FILL(PREV) ALIGN TO FIRST OBSERVATION";
            case "WJ" ->
                    "SELECT m.id, count(), sum(s.v), avg(s.d) FROM m WINDOW JOIN t s RANGE BETWEEN 10_000 PRECEDING AND CURRENT ROW EXCLUDE PREVAILING";
            case "WJ_FILTERED" -> "SELECT m.id, count(), sum(s.v), avg(s.d) FROM m WINDOW JOIN t s ON (s.v % 2 = 0) "
                    + "RANGE BETWEEN 10_000 PRECEDING AND CURRENT ROW EXCLUDE PREVAILING";
            case "WJ_KEYED" -> "SELECT m.id, count(), sum(s.v), avg(s.d) FROM m WINDOW JOIN t s ON (m.ks = s.ks) "
                    + "RANGE BETWEEN 100_000 PRECEDING AND CURRENT ROW INCLUDE PREVAILING";
            // the aggregates of SB_KEYLESS over the same rows without a key: the floor of a SAMPLE BY whose rows find their
            // bucket's group without a key lookup
            case "GB_KEYLESS" -> "SELECT count(), sum(v), avg(d), min(v), max(d) FROM t";
            default -> throw new IllegalArgumentException(shape);
        };
    }
}
