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
import io.questdb.cairo.DefaultCairoConfiguration;
import io.questdb.cairo.SqlJitMode;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.log.LogFactory;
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
import org.openjdk.jmh.runner.Runner;
import org.openjdk.jmh.runner.RunnerException;
import org.openjdk.jmh.runner.options.Options;
import org.openjdk.jmh.runner.options.OptionsBuilder;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Comparator;
import java.util.concurrent.TimeUnit;

/**
 * A filter that joins a number of conditions with AND: {@code filter} runs it over a million rows in Java, and
 * {@code compile} compiles it. The shapes:
 * <ul>
 *     <li>{@code same}: every condition compares the same column and keeps every row, so the filter evaluates them
 *     all</li>
 *     <li>{@code mixed}: as {@code same}, with the conditions over columns of four types in turn</li>
 *     <li>{@code selective}: each condition keeps half of the rows that the ones before it keep, so most rows need only
 *     the first two</li>
 * </ul>
 * With {@code others}, the JVM runs filters of other shapes first, as on a server, so it inlines fewer calls of the
 * measured filter.
 * <p>
 * The class uses only APIs that predate it, so it runs unchanged against a base commit.
 */
@State(Scope.Thread)
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.MICROSECONDS)
@Warmup(iterations = 4, time = 1)
@Measurement(iterations = 5, time = 1)
@Fork(value = 1, jvmArgsAppend = {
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
public class ConjunctionBenchmark {
    // run before the measurement when others is true, so that the JVM has seen filters of other shapes
    private static final String[] OTHER_FILTERS = {
            "x > 5 OR i < 3",
            "NOT (d < 0.1 OR s = 4)",
            "x IN (1, 2, 3) OR s > 5",
            "i BETWEEN 5 AND 900_000 AND d < 0.9",
            "x + i > 7 AND s * 2 < 90 AND d * 3 > 0.1",
            "s = 7",
            "(x > 5 AND i > 5) OR (d > 0.5 AND s > 50 AND x < 5_000_000)"
    };
    @Param({"2", "4", "5", "6", "7", "8", "16"})
    public int conditions;
    @Param({"false", "true"})
    public boolean others;
    @Param({"same", "mixed", "selective"})
    public String shape;
    private SqlCompiler compiler;
    private SqlExecutionContextImpl context;
    private CairoEngine engine;
    private RecordCursorFactory factory;
    private Path root;
    private String sql;

    public static void main(String[] args) throws RunnerException {
        final Options options = new OptionsBuilder()
                .include(ConjunctionBenchmark.class.getSimpleName())
                .build();
        new Runner(options).run();
    }

    @Benchmark
    public void compile() throws SqlException {
        Misc.free(compiler.compile(sql, context).getRecordCursorFactory());
    }

    @Benchmark
    public long filter() throws SqlException {
        try (RecordCursor cursor = factory.getCursor(context)) {
            cursor.hasNext();
            return cursor.getRecord().getLong(0);
        }
    }

    @Setup
    public void setUp() throws Exception {
        LogFactory.haltInstance();
        root = Files.createTempDirectory("conjunction-");
        try {
            final DefaultCairoConfiguration configuration = new DefaultCairoConfiguration(root.toString());
            engine = new CairoEngine(configuration);
            context = new SqlExecutionContextImpl(engine, 1)
                    .with(configuration.getFactoryProvider().getSecurityContextFactory().getRootContext());
            context.setJitMode(SqlJitMode.JIT_MODE_DISABLED);
            compiler = engine.getSqlCompiler();
            engine.execute("CREATE TABLE t AS (SELECT rnd_long(0, 1_000_000_000, 0) x, rnd_int(0, 1_000_000, 0) i, rnd_double() d, rnd_short(1, 100) s"
                    + " FROM long_sequence(1_000_000))", context);
            final StringBuilder sink = new StringBuilder("SELECT count() FROM t WHERE ");
            for (int i = 0; i < conditions; i++) {
                sink.append(i > 0 ? " AND " : "");
                switch (shape) {
                    case "same" -> sink.append("x != ").append(-1 - i);
                    case "mixed" -> sink.append(switch (i % 4) {
                        case 0 -> "x != ";
                        case 1 -> "i > ";
                        case 2 -> "d > ";
                        default -> "s != ";
                    }).append(-1 - i);
                    case "selective" -> sink.append("x < ").append(1_000_000_000L >> (i + 1));
                    default -> throw new IllegalArgumentException("unknown shape: " + shape);
                }
            }
            if (others) {
                runOtherFilters();
            }
            sql = sink.toString();
            factory = compiler.compile(sql, context).getRecordCursorFactory();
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

    private void runOtherFilters() throws SqlException {
        for (int i = 0; i < 40; i++) {
            for (String filter : OTHER_FILTERS) {
                try (
                        RecordCursorFactory other = compiler.compile("SELECT count() FROM t WHERE " + filter, context).getRecordCursorFactory();
                        RecordCursor cursor = other.getCursor(context)
                ) {
                    cursor.hasNext();
                }
            }
        }
    }
}
