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
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.engine.functions.bind.BindVariableServiceImpl;
import io.questdb.log.LogFactory;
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

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Comparator;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;

/**
 * Reads indexed SYMBOL keys under ORDER BY the designated timestamp and another column with a constant LIMIT, from a
 * table of 2,000,000 rows whose every row holds one of the keys the query reads, with the server's default page frame
 * sizes and one worker. The planner merges the keys row by row, so that the sort stops early, or a page frame at a
 * time through a bit set, depending on the LIMIT and the key count. Partitions of 1,000,000 rows read full page
 * frames; partitions of 100,000 rows read page frames a tenth of the size the planner assumes.
 */
@State(Scope.Thread)
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.MILLISECONDS)
@Warmup(iterations = 3, time = 1)
@Measurement(iterations = 5, time = 1)
@Fork(value = 1, jvmArgsAppend = {
        "-Xms2g",
        "-Xmx2g",
        "-XX:+UseParallelGC",
        "--sun-misc-unsafe-memory-access=allow",
        "--enable-native-access=ALL-UNNAMED",
        "--add-exports=java.base/jdk.internal.vm=ALL-UNNAMED"
})
public class SymbolIndexTopKBenchmark {
    private static final long ROW_COUNT = 2_000_000;
    @Param({"1000", "50000", "100000", "1000000"})
    public long limit;
    @Param({"1000000", "100000"})
    public long partitionRows;
    @Param({"IN_4", "IN_128", "NOT_EQUAL_64"})
    public String predicate;
    private SqlExecutionContextImpl ctx;
    private CairoEngine engine;
    private RecordCursorFactory factory;
    private Path root;

    public static void main(String[] args) throws RunnerException {
        Options opt = new OptionsBuilder()
                .include(SymbolIndexTopKBenchmark.class.getSimpleName())
                .build();
        new Runner(opt).run();
        LogFactory.haltInstance();
    }

    @Benchmark
    public long read() throws SqlException {
        long sum = 0;
        try (RecordCursor cursor = factory.getCursor(ctx)) {
            final Record record = cursor.getRecord();
            while (cursor.hasNext()) {
                sum += record.getLong(1);
            }
        }
        return sum;
    }

    @Setup(Level.Trial)
    public void setup() throws Exception {
        root = Files.createTempDirectory("symbol-index-top-k-bench-");
        final DefaultCairoConfiguration configuration = new DefaultCairoConfiguration(root.toString()) {
            @Override
            public int getSqlPageFrameMaxRows() {
                return 1_000_000;
            }

            @Override
            public int getSqlPageFrameMinRows() {
                return 100_000;
            }
        };
        engine = new CairoEngine(configuration);
        engine.load();
        ctx = new SqlExecutionContextImpl(engine, 1).with(
                configuration.getFactoryProvider().getSecurityContextFactory().getRootContext(),
                new BindVariableServiceImpl(configuration),
                null,
                -1,
                null
        );
        final int symbolCount;
        final String keys;
        switch (predicate) {
            case "IN_4" -> {
                symbolCount = 4;
                keys = "sym IN (" + keyList(symbolCount) + ")";
            }
            case "IN_128" -> {
                symbolCount = 128;
                keys = "sym IN (" + keyList(symbolCount) + ")";
            }
            case "NOT_EQUAL_64" -> {
                symbolCount = 64;
                keys = "sym != 'none'";
            }
            default -> throw new IllegalArgumentException("unknown predicate: " + predicate);
        }
        engine.execute(
                "CREATE TABLE t AS (SELECT ('s' || (x % " + symbolCount + "))::SYMBOL sym, x, "
                        + "timestamp_sequence(0, " + 86_400_000_000L / partitionRows + ") ts "
                        + "FROM long_sequence(" + ROW_COUNT + ")), "
                        + "INDEX(sym) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL",
                ctx
        );
        factory = engine.select("SELECT ts, x FROM t WHERE " + keys + " AND x > 0 ORDER BY ts, x LIMIT " + limit, ctx);
    }

    @TearDown(Level.Trial)
    public void tearDown() throws IOException {
        factory.close();
        ctx.close();
        engine.close();
        try (Stream<Path> paths = Files.walk(root)) {
            paths.sorted(Comparator.reverseOrder()).forEach(path -> path.toFile().delete());
        }
    }

    private static String keyList(int count) {
        final StringBuilder keys = new StringBuilder();
        for (int i = 0; i < count; i++) {
            if (i > 0) {
                keys.append(", ");
            }
            keys.append("'s").append(i).append('\'');
        }
        return keys.toString();
    }
}
