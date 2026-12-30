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
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.TextPlanSink;
import io.questdb.mp.WorkerPool;
import io.questdb.mp.WorkerPoolConfiguration;
import io.questdb.mp.WorkerPoolMode;
import io.questdb.mp.WorkerPoolUtils;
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

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Comparator;
import java.util.concurrent.TimeUnit;

/**
 * GROUP BY and SAMPLE BY over views that filter a table, with and without renamed columns.
 */
@State(Scope.Benchmark)
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.MICROSECONDS)
@Warmup(iterations = 5, time = 1)
@Measurement(iterations = 5, time = 1)
@Fork(value = 2, jvmArgsAppend = {
        "-Xms2g",
        "-Xmx2g",
        "-XX:+UseParallelGC",
        "--sun-misc-unsafe-memory-access=allow",
        "--enable-native-access=ALL-UNNAMED",
        "--add-opens=java.base/java.lang=ALL-UNNAMED",
        "--add-opens=java.base/java.lang.reflect=ALL-UNNAMED",
        "--add-opens=java.base/java.nio=ALL-UNNAMED",
        "--add-opens=java.base/java.time.zone=ALL-UNNAMED",
        "--add-exports=java.base/jdk.internal.vm=ALL-UNNAMED"
})
public class ViewGroupByBenchmark {
    @Param({"100000"})
    public int frameRows;
    // false for a revision that aggregates the workload on one thread: setUp() fails on any other plan
    @Param({"true"})
    public boolean parallel;
    @Param({"fiber"})
    public String poolMode;
    @Param({"1000", "2000000"})
    public int rowCount;
    @Param({"4"})
    public int workers;
    @Param({
            "keyed", "renamed_keyed", "renamed_unkeyed", "renamed_keyed_wide", "subquery_arg",
            "sample_by", "keyed_sample_by", "keyed_sample_by_wide", "renamed_sample_by", "sample_by_limit",
            "sample_by_limit_case8"
    })
    public String workload;
    private int[] columnTypes;
    private SqlCompiler compiler;
    private SqlExecutionContextImpl context;
    private CairoEngine engine;
    private RecordCursorFactory factory;
    private Path root;
    private WorkerPool workerPool;

    @Benchmark
    public void aggregate(Blackhole blackhole) throws Exception {
        try (RecordCursor cursor = factory.getCursor(context)) {
            final Record record = cursor.getRecord();
            while (cursor.hasNext()) {
                for (int i = 0; i < columnTypes.length; i++) {
                    switch (columnTypes[i]) {
                        case ColumnType.TIMESTAMP -> blackhole.consume(record.getTimestamp(i));
                        case ColumnType.LONG -> blackhole.consume(record.getLong(i));
                        case ColumnType.SYMBOL -> blackhole.consume(record.getInt(i));
                        case ColumnType.DOUBLE -> blackhole.consume(record.getDouble(i));
                        default -> throw new IllegalStateException("unexpected result type: " + columnTypes[i]);
                    }
                }
            }
        }
    }

    @Setup
    public void setUp() throws Exception {
        root = Files.createTempDirectory("view-group-by-");
        try {
            final DefaultCairoConfiguration configuration = new DefaultCairoConfiguration(root.toString()) {
                @Override
                public int getSqlPageFrameMaxRows() {
                    return frameRows;
                }

                @Override
                public int getSqlPageFrameMinRows() {
                    return frameRows;
                }

                @Override
                public int getSqlParallelFilterDispatchLimit() {
                    return Math.min(Math.max(1, workers), 32);
                }
            };
            engine = new CairoEngine(configuration);
            final WorkerPoolMode workerPoolMode = switch (poolMode) {
                case "legacy" -> WorkerPoolMode.LEGACY;
                case "fiber" -> WorkerPoolMode.FIBER_HOST;
                default -> throw new IllegalArgumentException("unknown pool mode: " + poolMode);
            };
            workerPool = new WorkerPool(new WorkerPoolConfiguration() {
                @Override
                public int getWorkerCount() {
                    return workers;
                }

                @Override
                public WorkerPoolMode getWorkerPoolMode() {
                    return workerPoolMode;
                }
            });
            WorkerPoolUtils.setupQueryJobs(workerPool, engine, true);
            workerPool.start();
            context = new SqlExecutionContextImpl(engine, workers)
                    .with(configuration.getFactoryProvider().getSecurityContextFactory().getRootContext());
            compiler = engine.getSqlCompiler();
            engine.execute("create table trades as (select timestamp_sequence('2024-01-01'::timestamp, 1000L) ts, "
                    + "x v, (x % 31)::double d, (x % 64)::symbol sym, x id from long_sequence(" + rowCount + ")) "
                    + "timestamp(ts) partition by day", context);
            engine.execute("create view v_trades as (select ts, sym, d, id from trades where v % 7 <> 0)", context);
            engine.execute("create view v_renamed as (select ts event_ts, sym instrument, d price, id trade_id from trades where v % 7 <> 0)", context);
            engine.execute("create view v_unfiltered as (select ts, sym, d, id from trades)", context);
            final String query = switch (workload) {
                case "keyed" -> "select sym, count(*), sum(d), avg(d) from v_trades";
                case "renamed_keyed" -> "select instrument, count(*), sum(price), avg(price) from v_renamed";
                case "renamed_unkeyed" -> "select count(*), sum(price), avg(price) from v_renamed";
                case "renamed_keyed_wide" -> "select trade_id % 100_000 k, count(*), sum(price) from v_renamed";
                case "subquery_arg" ->
                        "select sym, sum(case when sym in (select sym from trades where v < 32) then d else 0 end) from v_trades";
                case "sample_by" -> "select ts, count(*), sum(d), avg(d) from v_trades sample by 1m";
                case "keyed_sample_by" -> "select ts, sym, count(*), sum(d) from v_trades sample by 1m";
                case "keyed_sample_by_wide" -> "select ts, id % 10_000 k, count(*), sum(d) from v_trades sample by 1m";
                case "renamed_sample_by" ->
                        "select event_ts, count(*), sum(price), avg(price) from v_renamed sample by 1m";
                case "sample_by_limit" -> "select ts, count(*), sum(d) from v_trades sample by 1m limit 3";
                case "sample_by_limit_case8" -> "select ts, "
                        + "sum(case when id % 8 = 0 then d else 0 end), "
                        + "sum(case when id % 8 = 1 then d else 0 end), "
                        + "sum(case when id % 8 = 2 then d else 0 end), "
                        + "sum(case when id % 8 = 3 then d else 0 end), "
                        + "sum(case when id % 8 = 4 then d else 0 end), "
                        + "sum(case when id % 8 = 5 then d else 0 end), "
                        + "sum(case when id % 8 = 6 then d else 0 end), "
                        + "sum(case when id % 8 = 7 then d else 0 end) "
                        + "from v_unfiltered sample by 1s limit 3";
                default -> throw new IllegalArgumentException("unknown workload: " + workload);
            };
            factory = compiler.compile(query, context).getRecordCursorFactory();
            final TextPlanSink plan = new TextPlanSink();
            plan.of(factory, context);
            boolean isParallel = false;
            for (int i = 1; i <= plan.getLineCount(); i++) {
                final String line = plan.getLine(i).toString();
                isParallel |= line.contains("Async") && line.contains("Group By");
            }
            final boolean isParallelExpected = parallel
                    && !workload.startsWith("keyed_sample_by")
                    && !workload.startsWith("sample_by_limit");
            if (isParallel != isParallelExpected) {
                throw new IllegalStateException("unexpected plan [parallel=" + isParallel + ", expected=" + isParallelExpected + "]: " + plan.getSink());
            }
            columnTypes = new int[factory.getMetadata().getColumnCount()];
            for (int i = 0; i < columnTypes.length; i++) {
                columnTypes[i] = ColumnType.tagOf(factory.getMetadata().getColumnType(i));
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
