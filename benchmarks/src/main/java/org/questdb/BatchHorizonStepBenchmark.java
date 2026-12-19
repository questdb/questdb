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
import io.questdb.griffin.QueryPendingException;
import io.questdb.griffin.SqlCompilerImpl;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.mp.WorkerPool;
import io.questdb.mp.continuation.TaskWait;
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
 * A HORIZON JOIN over a native or Parquet slave, keyed or by time alone, at two offsets or at the eleven of a ten-second
 * range, which a filter makes a frame lookup of a serial join or leaves a slave that a serial join sweeps, or the
 * drivers of a parallel join look up, with and without a task-wait sink, as a SQL connection's fiber reads a result, on
 * either engine. A dense master has 1,000,000 rows a millisecond apart over a slave of 150,000 rows 7 milliseconds
 * apart; a sparse one 100,000 rows 10 milliseconds apart over a slave of 3,000,000 rows 333 microseconds apart. Half the
 * keys of the master have no row in the slave.
 */
@State(Scope.Benchmark)
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.MILLISECONDS)
@Warmup(iterations = 2, time = 2)
@Measurement(iterations = 4, time = 2)
@Fork(1)
public class BatchHorizonStepBenchmark {

    @Param({"BATCH", "LEGACY"})
    public String engineName;

    @Param({"DENSE", "SPARSE"})
    public String master;

    @Param({"SMALL", "LARGE"})
    public String offsets;

    @Param({"FILTERED", "UNFILTERED", "UNKEYED"})
    public String shape;

    @Param({"NATIVE", "PARQUET"})
    public String slave;

    @Param({"false", "true"})
    public boolean taskWait;

    @Param({"1", "4"})
    public int workers;

    private final TaskWait.Sink sink = wait -> pendingWait = wait;
    private SqlCompilerImpl compiler;
    private SqlExecutionContext ctx;
    private CairoEngine engine;
    private RecordCursorFactory factory;
    // the wait the cursor registered before it returned with saved state, see #hasNext
    private TaskWait pendingWait;
    private Path tempRoot;
    private WorkerPool workerPool;

    public static void main(String[] args) throws RunnerException {
        Options opt = new OptionsBuilder()
                .include(BatchHorizonStepBenchmark.class.getSimpleName())
                .build();
        new Runner(opt).run();
    }

    @Benchmark
    public void run(Blackhole bh) throws SqlException {
        final TaskWait.Sink previous = taskWait ? TaskWait.enter(sink) : null;
        try (RecordCursor cursor = factory.getCursor(ctx)) {
            final Record record = cursor.getRecord();
            while (hasNext(cursor)) {
                bh.consume(record.getLong(0));
                bh.consume(record.getLong(1));
            }
        } finally {
            if (taskWait) {
                TaskWait.enter(previous);
            }
        }
    }

    @Setup(Level.Trial)
    public void setUp() throws Exception {
        tempRoot = Files.createTempDirectory("batchhorizonstepbench-");
        final CairoConfiguration configuration = new DefaultCairoConfiguration(tempRoot.toString());
        engine = new CairoEngine(configuration);
        workerPool = BenchmarkQueryPool.start("batchhorizonstepbench", workers, engine);
        ctx = new SqlExecutionContextImpl(engine, workers)
                .with(configuration.getFactoryProvider().getSecurityContextFactory().getRootContext(), null, null, -1, null);
        compiler = new SqlCompilerImpl(engine);
        if ("DENSE".equals(master)) {
            engine.execute("CREATE TABLE m AS (SELECT x id, x % 20_000 k, (x * 1_000L)::TIMESTAMP ts FROM long_sequence(1_000_000)) "
                    + "TIMESTAMP(ts) PARTITION BY HOUR", ctx);
            // half the keys of m
            engine.execute("CREATE TABLE s AS (SELECT x id, (x * 2) % 20_000 k, x * 3 v, (x * 7_000L)::TIMESTAMP ts FROM long_sequence(150_000)) "
                    + "TIMESTAMP(ts) PARTITION BY HOUR", ctx);
        } else {
            engine.execute("CREATE TABLE m AS (SELECT x id, x % 200 k, (x * 10_000L)::TIMESTAMP ts FROM long_sequence(100_000)) "
                    + "TIMESTAMP(ts) PARTITION BY HOUR", ctx);
            // half the keys of m
            engine.execute("CREATE TABLE s AS (SELECT x id, (x * 2) % 200 k, x * 3 v, (x * 333L)::TIMESTAMP ts FROM long_sequence(3_000_000)) "
                    + "TIMESTAMP(ts) PARTITION BY HOUR", ctx);
        }
        if ("PARQUET".equals(slave)) {
            engine.execute("ALTER TABLE s CONVERT PARTITION TO PARQUET WHERE ts >= 0", ctx);
        }
        ctx.setQueryEngine(QueryEngine.valueOf(engineName));
        final String slaveTable = switch (shape) {
            case "FILTERED" -> "(s WHERE v > 0) s ON (k)";
            case "UNFILTERED" -> "s ON (k)";
            default -> "s s";
        };
        final String offsetList = "SMALL".equals(offsets) ? "LIST (-1s, 1s)" : "RANGE FROM -5s TO 5s STEP 1s";
        factory = compiler.compile("SELECT m.id, s.v FROM m HORIZON JOIN " + slaveTable + " " + offsetList + " AS h", ctx).getRecordCursorFactory();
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

    /**
     * Reads the cursor on as a SQL connection's task does when the cursor returns with saved state: it waits for the
     * wait the cursor registered to fire, and calls it again.
     */
    private boolean hasNext(RecordCursor cursor) {
        while (true) {
            try {
                return cursor.hasNext();
            } catch (QueryPendingException e) {
                final TaskWait wait = pendingWait;
                pendingWait = null;
                TaskWait.awaitInPlace(wait);
            }
        }
    }
}
