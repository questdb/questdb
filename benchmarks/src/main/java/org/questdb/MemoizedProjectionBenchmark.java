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
import io.questdb.griffin.SqlCompilerImpl;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.std.Misc;
import io.questdb.std.str.StringSink;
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
 * Reads every row of a projection whose columns the query references more than once, which makes
 * the optimiser memoize them. A memoizer getter runs for every such column of every row, so its
 * cost shows here.
 * <ul>
 * <li>{@code longs}: three memoized LONG expressions, each read through the projection and through
 * the columns that reference it;</li>
 * <li>{@code strings}: a memoized STRING expression;</li>
 * <li>{@code asofJoin}: a no-key ASOF join whose slave is a projection with a memoized timestamp,
 * which the join reads through both of the slave cursor's records;</li>
 * <li>{@code asofCostly}: the same join over a timestamp that is costly to compute. The join reads
 * the timestamp of every slave row through both records, and each record computes its own.</li>
 * </ul>
 */
@State(Scope.Benchmark)
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.MILLISECONDS)
@Warmup(iterations = 3, time = 2)
@Measurement(iterations = 5, time = 2)
@Fork(value = 2, jvmArgsAppend = {"--add-exports=java.base/jdk.internal.vm=ALL-UNNAMED", "--enable-native-access=ALL-UNNAMED"})
public class MemoizedProjectionBenchmark {
    private static final int ROWS = 1_000_000;

    @Param({"longs", "strings", "asofJoin", "asofCostly"})
    public String shape;

    private SqlCompilerImpl compiler;
    private SqlExecutionContext context;
    private CairoEngine engine;
    private RecordCursorFactory factory;
    private Path tempRoot;

    public static void main(String[] args) throws RunnerException {
        final Options options = new OptionsBuilder()
                .include(MemoizedProjectionBenchmark.class.getSimpleName())
                .build();
        new Runner(options).run();
    }

    @Benchmark
    public long run() throws SqlException {
        long checksum = 0;
        try (RecordCursor cursor = factory.getCursor(context)) {
            final Record record = cursor.getRecord();
            switch (shape) {
                case "longs" -> {
                    while (cursor.hasNext()) {
                        checksum += record.getLong(0) + record.getLong(1) + record.getLong(2)
                                + record.getLong(3) + record.getLong(4) + record.getLong(5);
                    }
                }
                case "strings" -> {
                    while (cursor.hasNext()) {
                        checksum += record.getStrA(0).length() + record.getStrA(1).length();
                    }
                }
                default -> {
                    while (cursor.hasNext()) {
                        checksum += record.getTimestamp(0) + record.getTimestamp(1) + record.getLong(2) + record.getLong(3);
                    }
                }
            }
        }
        return checksum;
    }

    @Setup(Level.Trial)
    public void setUp() throws Exception {
        tempRoot = Files.createTempDirectory("memoized-projection-bench-");
        final CairoConfiguration configuration = new DefaultCairoConfiguration(tempRoot.toString());
        engine = new CairoEngine(configuration);
        context = new SqlExecutionContextImpl(engine, 1)
                .with(
                        configuration.getFactoryProvider().getSecurityContextFactory().getRootContext(),
                        null,
                        null,
                        -1,
                        null
                );
        compiler = new SqlCompilerImpl(engine);
        engine.execute("CREATE TABLE tab (x LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY", context);
        engine.execute("INSERT INTO tab SELECT x, timestamp_sequence('2026-01-01', 1_000) FROM long_sequence(" + ROWS + ")", context);

        final String sql = switch (shape) {
            case "longs" -> "SELECT x * 2 a, a + 1 a1, x * 3 b, b + 1 b1, x * 5 c, c + 1 c1 FROM tab";
            case "strings" -> "SELECT concat('s', x::string) s, s || '!' s1 FROM tab";
            case "asofCostly" -> """
                    WITH shifted AS ((
                        SELECT to_timestamp(to_str(dateadd('T', 1, ts), 'yyyy-MM-ddTHH:mm:ss.SSSUUU'), 'yyyy-MM-ddTHH:mm:ss.SSSUUU') sts, x * 2 a
                        FROM tab
                    ) TIMESTAMP(sts))
                    SELECT tab.ts, sts, tab.ts - sts age, a + sts::long a1 FROM tab ASOF JOIN shifted
                    """;
            default -> """
                    WITH shifted AS ((SELECT dateadd('T', 1, ts) sts, x * 2 a FROM tab) TIMESTAMP(sts))
                    SELECT tab.ts, sts, tab.ts - sts age, a + sts::long a1 FROM tab ASOF JOIN shifted
                    """;
        };
        factory = compiler.compile(sql, context).getRecordCursorFactory();
        // a plan without a memoizer measures nothing this benchmark is about
        final StringSink plan = new StringSink();
        try (RecordCursorFactory explain = compiler.compile("EXPLAIN " + sql, context).getRecordCursorFactory();
             RecordCursor cursor = explain.getCursor(context)) {
            final Record record = cursor.getRecord();
            while (cursor.hasNext()) {
                plan.put(record.getStrA(0)).put('\n');
            }
        }
        if (!plan.toString().contains("memoize(")) {
            throw new IllegalStateException("the plan has no memoized column:\n" + plan);
        }
    }

    @TearDown(Level.Trial)
    public void tearDown() throws Exception {
        factory = Misc.free(factory);
        compiler = Misc.free(compiler);
        engine = Misc.free(engine);
        if (tempRoot != null && Files.exists(tempRoot)) {
            try (Stream<Path> stream = Files.walk(tempRoot)) {
                stream.sorted(Comparator.reverseOrder()).forEach(path -> {
                    try {
                        Files.deleteIfExists(path);
                    } catch (Exception ignore) {
                    }
                });
            }
            tempRoot = null;
        }
    }
}
