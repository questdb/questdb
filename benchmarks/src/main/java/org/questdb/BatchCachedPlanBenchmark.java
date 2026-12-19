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
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.DefaultCairoConfiguration;
import io.questdb.cairo.SqlJitMode;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cutlass.SelectCache;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompilerImpl;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.batch.BatchTestHooks;
import io.questdb.mp.WorkerPool;
import io.questdb.std.AssociativeCache;
import io.questdb.std.BytecodeAssembler;
import io.questdb.std.ConcurrentAssociativeCache;
import io.questdb.std.DefaultConcurrentCacheConfiguration;
import io.questdb.std.Misc;
import org.openjdk.jmh.annotations.AuxCounters;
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
import org.openjdk.jmh.annotations.Threads;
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
 * Executions of one cached batch plan, which a request polls from a select cache as HTTP does: one thread executing
 * it again and again, eight threads executing it at once, and the preparation of the plan without a cache. Each
 * execution reads every column of every row. The auxiliary counters report what the executions of a benchmark thread
 * compiled: the plans generated, a sub-query's included, the JIT filters compiled to native code and the classes
 * defined. Work on other threads, such as the drivers', is not counted; batch generation runs on the opening thread.
 */
@State(Scope.Benchmark)
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.MICROSECONDS)
@Warmup(iterations = 3, time = 1)
@Measurement(iterations = 5, time = 1)
@Fork(value = 1, jvmArgsAppend = {
        "--add-exports=java.base/jdk.internal.vm=ALL-UNNAMED",
        "--add-opens=java.base/java.lang=ALL-UNNAMED",
        "--add-opens=java.base/java.nio=ALL-UNNAMED",
        "--enable-native-access=ALL-UNNAMED",
        "--sun-misc-unsafe-memory-access=allow"
})
public class BatchCachedPlanBenchmark {
    private static final ThreadLocal<Counters> COUNTERS = new ThreadLocal<>();
    private static final String KEY = "plan";

    @Param({"1000", "1000000"})
    public int rows;

    @Param({"JIT_FILTER", "KEYED_GROUP_BY", "HASH_JOIN", "ORDERED_WINDOW", "SCALAR_SUBQUERY", "UNION_DISTINCT"})
    public String shape;

    @Param({"0", "4"})
    public int workers;

    private AssociativeCache<RecordCursorFactory> cache;
    private CairoEngine engine;
    private Path tempRoot;
    private WorkerPool workerPool;

    public static void main(String[] args) throws RunnerException {
        Options opt = new OptionsBuilder()
                .include(BatchCachedPlanBenchmark.class.getSimpleName())
                .build();
        new Runner(opt).run();
    }

    @Benchmark
    @Threads(1)
    public void executeCached(Session session, Counters counters, Blackhole bh) throws SqlException {
        execute(session, counters, bh);
    }

    @Benchmark
    @Threads(8)
    public void executeCachedConcurrent(Session session, Counters counters, Blackhole bh) throws SqlException {
        execute(session, counters, bh);
    }

    @Benchmark
    @Threads(1)
    public void prepare(Session session, Counters counters, Blackhole bh) throws SqlException {
        try (RecordCursorFactory factory = session.compiler.compile(sql(), session.context).getRecordCursorFactory()) {
            bh.consume(factory.getMetadata().getColumnCount());
        }
        counters.executions++;
    }

    @Setup(Level.Trial)
    public void setUp() throws Exception {
        tempRoot = Files.createTempDirectory("batchcachedplanbench-");
        final CairoConfiguration configuration = new DefaultCairoConfiguration(tempRoot.toString());
        engine = new CairoEngine(configuration);
        workerPool = BenchmarkQueryPool.start("batchcachedplanbench", workers, engine);
        try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine); SqlExecutionContextImpl context = newContext()) {
            engine.execute("CREATE TABLE t AS (SELECT x id, ('k' || (x % 5))::SYMBOL k, (x % 100)::DOUBLE v, (x * 1_000_000)::TIMESTAMP ts"
                    + " FROM long_sequence(" + rows + ")) TIMESTAMP(ts) PARTITION BY HOUR", context);
            engine.execute("CREATE TABLE u AS (SELECT ('k' || x)::SYMBOL k, x * 10 w FROM long_sequence(4))", context);
            cache = new ConcurrentAssociativeCache<>(DefaultConcurrentCacheConfiguration.DEFAULT);
            SelectCache.release(cache, KEY, compiler.compile(sql(), context).getRecordCursorFactory(), true);
        }
        engine.getBatchTestHooks().setCompileObserver(new BatchTestHooks.CompileObserver() {
            @Override
            public void onGenerate() {
                final Counters counters = COUNTERS.get();
                if (counters != null) {
                    counters.generations++;
                }
            }

            @Override
            public void onJitCompile() {
                final Counters counters = COUNTERS.get();
                if (counters != null) {
                    counters.jitCompiles++;
                }
            }

            @Override
            public void onJitSerialize() {
            }
        });
        BytecodeAssembler.setClassDefinitionObserver(() -> {
            final Counters counters = COUNTERS.get();
            if (counters != null) {
                counters.classesDefined++;
            }
        });
    }

    @TearDown(Level.Trial)
    public void tearDown() throws Exception {
        engine.getBatchTestHooks().setCompileObserver(null);
        BytecodeAssembler.setClassDefinitionObserver(null);
        cache = Misc.free(cache);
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

    private void execute(Session session, Counters counters, Blackhole bh) throws SqlException {
        final RecordCursorFactory plan = SelectCache.poll(cache, KEY);
        if (plan == null) {
            throw new IllegalStateException("cached plan is missing");
        }
        try {
            try (RecordCursor cursor = plan.getCursor(session.context)) {
                final Record record = cursor.getRecord();
                final RecordMetadata metadata = plan.getMetadata();
                final int columns = metadata.getColumnCount();
                while (cursor.hasNext()) {
                    for (int i = 0; i < columns; i++) {
                        switch (ColumnType.tagOf(metadata.getColumnType(i))) {
                            case ColumnType.LONG -> bh.consume(record.getLong(i));
                            case ColumnType.DOUBLE -> bh.consume(record.getDouble(i));
                            case ColumnType.SYMBOL -> bh.consume(record.getSymA(i));
                            case ColumnType.STRING -> bh.consume(record.getStrA(i));
                            case ColumnType.VARCHAR -> bh.consume(record.getVarcharA(i));
                            default -> throw new IllegalStateException("unexpected cached benchmark column type " + metadata.getColumnType(i));
                        }
                    }
                }
            }
        } catch (Throwable th) {
            plan.close();
            throw th;
        }
        SelectCache.release(cache, KEY, plan, true);
        counters.executions++;
    }

    private SqlExecutionContextImpl newContext() {
        final SqlExecutionContextImpl context = new SqlExecutionContextImpl(engine, Math.max(workers, 1))
                .with(engine.getConfiguration().getFactoryProvider().getSecurityContextFactory().getRootContext(), null, null, -1, null);
        context.setQueryEngine(QueryEngine.BATCH);
        context.setJitMode(SqlJitMode.JIT_MODE_ENABLED);
        return context;
    }

    private String sql() {
        return switch (shape) {
            case "JIT_FILTER" -> "SELECT id, v FROM t WHERE v > 50 AND k = 'k1'";
            case "KEYED_GROUP_BY" -> "SELECT k, count() c, sum(id) s FROM t GROUP BY k ORDER BY k";
            case "HASH_JOIN" -> "SELECT t.id, u.w FROM t JOIN u ON k";
            case "ORDERED_WINDOW" -> "SELECT id, row_number() OVER (PARTITION BY k ORDER BY ts) rn FROM t";
            case "SCALAR_SUBQUERY" -> "SELECT id, v FROM t WHERE v > (SELECT avg(v) FROM t)";
            case "UNION_DISTINCT" -> "SELECT k FROM t UNION SELECT k FROM u";
            default -> throw new IllegalArgumentException(shape);
        };
    }

    /**
     * The compilation work of one benchmark thread's operations in the current iteration.
     */
    @State(Scope.Thread)
    @AuxCounters(AuxCounters.Type.EVENTS)
    public static class Counters {
        public long classesDefined;
        public long executions;
        public long generations;
        public long jitCompiles;

        @Setup(Level.Iteration)
        public void setUp() {
            classesDefined = 0;
            executions = 0;
            generations = 0;
            jitCompiles = 0;
            COUNTERS.set(this);
        }
    }

    /**
     * A benchmark thread's execution context, and its compiler for {@link #prepare}.
     */
    @State(Scope.Thread)
    public static class Session {
        private SqlCompilerImpl compiler;
        private SqlExecutionContextImpl context;

        @Setup(Level.Trial)
        public void setUp(BatchCachedPlanBenchmark benchmark) {
            context = benchmark.newContext();
            compiler = new SqlCompilerImpl(benchmark.engine);
        }

        @TearDown(Level.Trial)
        public void tearDown() {
            compiler = Misc.free(compiler);
            context = Misc.free(context);
        }
    }
}
