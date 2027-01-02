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
import io.questdb.cairo.SqlJitMode;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompilerImpl;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.engine.functions.bind.BindVariableServiceImpl;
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
 * One execution of a projection or a filter on the batch engine, whose expressions read columns, a bind variable, text,
 * symbol keys, CASE keys and a function input: the parts each expression binds to every batch. The NESTED shapes nest
 * arithmetic kernels, whose operands are kernels themselves.
 */
@State(Scope.Benchmark)
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.MILLISECONDS)
@Warmup(iterations = 3, time = 1)
@Measurement(iterations = 5, time = 1)
@Fork(value = 1, jvmArgsAppend = {
        "--add-exports=java.base/jdk.internal.vm=ALL-UNNAMED",
        "--add-opens=java.base/java.lang=ALL-UNNAMED",
        "--add-opens=java.base/java.nio=ALL-UNNAMED",
        "--enable-native-access=ALL-UNNAMED",
        "--sun-misc-unsafe-memory-access=allow"
})
public class BatchExpressionBenchmark {
    @Param({"10000", "1000000"})
    public int rows;

    @Param({"FIXED", "FILTER", "TEXT", "SYMBOL", "CASE", "FUNCTION", "MIXED", "NESTED", "NESTED_FILTER", "NESTED_SUM"})
    public String shape;

    private SqlExecutionContextImpl context;
    private CairoEngine engine;
    private RecordCursorFactory factory;
    private Path tempRoot;

    public static void main(String[] args) throws RunnerException {
        Options opt = new OptionsBuilder()
                .include(BatchExpressionBenchmark.class.getSimpleName())
                .build();
        new Runner(opt).run();
    }

    @Benchmark
    public void execute(Blackhole bh) throws SqlException {
        try (RecordCursor cursor = factory.getCursor(context)) {
            final Record record = cursor.getRecord();
            final int columns = factory.getMetadata().getColumnCount();
            while (cursor.hasNext()) {
                for (int i = 0; i < columns; i++) {
                    bh.consume(record.getLong(i));
                }
            }
        }
    }

    @Setup(Level.Trial)
    public void setUp() throws Exception {
        tempRoot = Files.createTempDirectory("batchexpressionbench-");
        final CairoConfiguration configuration = new DefaultCairoConfiguration(tempRoot.toString());
        engine = new CairoEngine(configuration);
        context = new SqlExecutionContextImpl(engine, 1)
                .with(engine.getConfiguration().getFactoryProvider().getSecurityContextFactory().getRootContext(),
                        new BindVariableServiceImpl(configuration), null, -1, null);
        context.setQueryEngine(QueryEngine.BATCH);
        // the filter's kernels, which a compiled filter would replace
        context.setJitMode(SqlJitMode.JIT_MODE_DISABLED);
        context.getBindVariableService().setLong(0, 5);
        try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
            engine.execute("CREATE TABLE t AS (SELECT x, ('k' || (x % 7))::SYMBOL k, ('s' || (x % 13))::VARCHAR s, rnd_uuid4() u"
                    + " FROM long_sequence(" + rows + "))", context);
            factory = compiler.compile(sql(), context).getRecordCursorFactory();
        }
    }

    @TearDown(Level.Trial)
    public void tearDown() throws Exception {
        factory = Misc.free(factory);
        context = Misc.free(context);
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
            case "FIXED" -> "SELECT x * $1 + 1 a, x % 3 b FROM t";
            case "FILTER" -> "SELECT x FROM t WHERE x * $1 + 1 > 1_000 AND x % 3 = 1";
            case "TEXT" -> "SELECT length(s)::LONG a, (s = 's3')::LONG b FROM t";
            case "SYMBOL" -> "SELECT (k = 'k1')::LONG a, (k IN ('k2', 'k3'))::LONG b FROM t";
            case "CASE" -> "SELECT (CASE x % 3 WHEN 0 THEN 10 WHEN 1 THEN 20 ELSE 30 END)::LONG a FROM t";
            case "FUNCTION" -> "SELECT length(concat(u, '-'))::LONG a FROM t";
            case "MIXED" ->
                    "SELECT x * $1 a, length(s)::LONG b, (k = 'k1')::LONG c, (CASE x % 3 WHEN 0 THEN 10 WHEN 1 THEN 20 ELSE 30 END)::LONG d,"
                            + " length(concat(u, '-'))::LONG e FROM t";
            case "NESTED" -> "SELECT (x * 3 + 1) * (x - 7) a FROM t";
            case "NESTED_FILTER" -> "SELECT x FROM t WHERE (x * 3 + 1) % 7 = 0";
            case "NESTED_SUM" -> "SELECT sum((x * 3 + 1) * (x - 7)) a FROM t";
            default -> throw new IllegalArgumentException(shape);
        };
    }
}
