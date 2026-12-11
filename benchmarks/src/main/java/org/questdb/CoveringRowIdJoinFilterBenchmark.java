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
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.DefaultCairoConfiguration;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.mp.WorkerPool;
import io.questdb.mp.WorkerPoolConfiguration;
import io.questdb.mp.WorkerPoolUtils;
import io.questdb.std.IntList;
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
 * SPLICE JOIN and HORIZON JOIN over a covering-index scan of one key with a residual filter, or with a WHERE above an
 * ORDER BY of the scan, which skips its sort for that WHERE. A stable filter runs as a parallel filter, which gives the
 * joins the random access they read their side with, or, for HORIZON JOIN, a filter the parallel join steals. A filter
 * that is unstable within an execution, rnd_double() here, runs serially and copies the rows it passes. Run against
 * the baseline and the candidate classes in fresh JVMs.
 */
@State(Scope.Benchmark)
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.MILLISECONDS)
@Warmup(iterations = 3, time = 1)
@Measurement(iterations = 5, time = 1)
@Fork(value = 1, jvmArgsAppend = "--add-exports=java.base/jdk.internal.vm=ALL-UNNAMED")
public class CoveringRowIdJoinFilterBenchmark {
    // a stable residual, an unstable one that keeps every row, and an unstable one that keeps one row in a hundred
    @Param({"price > 0", "rnd_double() < 2", "rnd_double() < 0.01"})
    public String filter;
    // the filter as the residual of the scan, or as a WHERE above an ORDER BY of the scan
    @Param({"splice", "horizon", "splice-ordered", "horizon-ordered"})
    public String join;
    @Param({"1000000"})
    public int rowsPerKey;
    @Param({"4"})
    public int workers;
    private final IntList doubleColumns = new IntList();
    private SqlCompiler compiler;
    private SqlExecutionContextImpl context;
    private CairoEngine engine;
    private RecordCursorFactory factory;
    private Path root;
    private WorkerPool workerPool;

    public static void main(String[] args) throws RunnerException {
        final Options options = new OptionsBuilder()
                .include(CoveringRowIdJoinFilterBenchmark.class.getSimpleName())
                .build();
        new Runner(options).run();
    }

    @Benchmark
    public void join(Blackhole blackhole) throws Exception {
        try (RecordCursor cursor = factory.getCursor(context)) {
            final Record record = cursor.getRecord();
            while (cursor.hasNext()) {
                for (int i = 0, n = doubleColumns.size(); i < n; i++) {
                    blackhole.consume(record.getDouble(doubleColumns.getQuick(i)));
                }
            }
        }
    }

    @Setup
    public void setUp() throws Exception {
        root = Files.createTempDirectory("covering-row-id-join-");
        try {
            final DefaultCairoConfiguration configuration = new DefaultCairoConfiguration(root.toString()) {
                @Override
                public boolean isSqlParallelFilterEnabled() {
                    return true;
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
            compiler = engine.getSqlCompiler();
            // the rows of A and B alternate a millisecond apart, and a quote of each key follows every tenth row
            engine.execute("CREATE TABLE ci (ts TIMESTAMP, sym SYMBOL INDEX TYPE POSTING EF INCLUDE (price), price DOUBLE)"
                    + " TIMESTAMP(ts) PARTITION BY DAY", context);
            engine.execute("INSERT INTO ci SELECT timestamp_sequence('2024-01-01', 1_000L),"
                    + " CASE WHEN x % 2 = 0 THEN 'A' ELSE 'B' END, x::DOUBLE FROM long_sequence(" + 2L * rowsPerKey + ")", context);
            engine.execute("CREATE TABLE quotes (ts TIMESTAMP, sym SYMBOL, bid DOUBLE) TIMESTAMP(ts) PARTITION BY DAY", context);
            engine.execute("INSERT INTO quotes SELECT timestamp_sequence('2024-01-01', 10_000L),"
                    + " CASE WHEN x % 2 = 0 THEN 'A' ELSE 'B' END, x::DOUBLE FROM long_sequence(" + rowsPerKey / 5 + ")", context);
            final String ordered = "(SELECT * FROM (SELECT ts, sym, price FROM ci WHERE sym = 'A' ORDER BY ts) WHERE " + filter + ")";
            final String sql = switch (join) {
                case "splice" ->
                        "SELECT * FROM (SELECT * FROM ci WHERE sym = 'A' AND " + filter + ") w SPLICE JOIN quotes q ON (w.sym = q.sym)";
                case "horizon" ->
                        "SELECT h.offset, count() c, sum(w.price) sp, avg(q.bid) ab FROM ci w HORIZON JOIN quotes q ON (w.sym = q.sym)"
                                + " LIST (0s, 1s) AS h WHERE w.sym = 'A' AND " + filter;
                case "splice-ordered" -> "SELECT * FROM " + ordered + " w SPLICE JOIN quotes q ON (w.sym = q.sym)";
                case "horizon-ordered" -> "SELECT h.offset, count() c, sum(w.price) sp, avg(q.bid) ab FROM " + ordered
                        + " w HORIZON JOIN quotes q ON (w.sym = q.sym) LIST (0s, 1s) AS h";
                default -> throw new IllegalArgumentException("unknown join: " + join);
            };
            factory = compiler.compile(sql, context).getRecordCursorFactory();
            final RecordMetadata metadata = factory.getMetadata();
            doubleColumns.clear();
            for (int i = 0, n = metadata.getColumnCount(); i < n; i++) {
                if (metadata.getColumnType(i) == ColumnType.DOUBLE) {
                    doubleColumns.add(i);
                }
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
