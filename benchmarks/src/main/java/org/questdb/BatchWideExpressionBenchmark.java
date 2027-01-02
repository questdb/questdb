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
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.QueryEngine;
import io.questdb.griffin.SqlCompilerImpl;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.engine.functions.bind.BindVariableServiceImpl;
import io.questdb.std.Decimal128;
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
 * Batch expressions over wide values: decimal arithmetic, UUID and LONG256 comparisons, array subscripts and a
 * GEOHASH choice, each over columns and over the result of another kernel.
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
public class BatchWideExpressionBenchmark {
    private final Decimal128 decimal = new Decimal128();
    @Param({"1000000"})
    public int rows;
    @Param({"DECIMAL128", "DECIMAL128_NESTED", "UUID_EQ", "UUID_EQ_COMPUTED", "LONG256_EQ", "ARRAY_SUBSCRIPT", "ARRAY_SUBSCRIPT_COMPUTED", "GEOHASH_CASE"})
    public String shape;
    private SqlExecutionContextImpl context;
    private CairoEngine engine;
    private RecordCursorFactory factory;
    private Path tempRoot;
    private int type;

    public static void main(String[] args) throws RunnerException {
        Options opt = new OptionsBuilder()
                .include(BatchWideExpressionBenchmark.class.getSimpleName())
                .build();
        new Runner(opt).run();
    }

    @Benchmark
    public void execute(Blackhole bh) throws SqlException {
        try (RecordCursor cursor = factory.getCursor(context)) {
            final Record record = cursor.getRecord();
            while (cursor.hasNext()) {
                switch (ColumnType.tagOf(type)) {
                    case ColumnType.BOOLEAN -> bh.consume(record.getBool(0));
                    case ColumnType.DOUBLE -> bh.consume(record.getDouble(0));
                    case ColumnType.GEOINT -> bh.consume(record.getGeoInt(0));
                    default -> {
                        record.getDecimal128(0, decimal);
                        bh.consume(decimal.getLow());
                    }
                }
            }
        }
    }

    @Setup(Level.Trial)
    public void setUp() throws Exception {
        tempRoot = Files.createTempDirectory("batchwideexpressionbench-");
        final CairoConfiguration configuration = new DefaultCairoConfiguration(tempRoot.toString());
        engine = new CairoEngine(configuration);
        context = new SqlExecutionContextImpl(engine, 1)
                .with(engine.getConfiguration().getFactoryProvider().getSecurityContextFactory().getRootContext(),
                        new BindVariableServiceImpl(configuration), null, -1, null);
        context.setQueryEngine(QueryEngine.BATCH);
        try (SqlCompilerImpl compiler = new SqlCompilerImpl(engine)) {
            engine.execute("CREATE TABLE t AS (SELECT x, to_uuid(x, -x) u, to_uuid(x % 7, -x) v, to_long256(x, x, x, x) w,"
                    + " to_long256(x % 7, x, x, x) z, (x * 1.5)::DECIMAL(30, 6) d, ARRAY[x::DOUBLE, -x::DOUBLE, 0.5 * x] a,"
                    + " make_geohash((x % 180) * 1.0, (x % 90) * 1.0, 30) g FROM long_sequence(" + rows + "))", context);
            factory = compiler.compile(sql(), context).getRecordCursorFactory();
            type = factory.getMetadata().getColumnType(0);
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
            case "DECIMAL128" -> "SELECT d + d e FROM t";
            case "DECIMAL128_NESTED" -> "SELECT (d + d) * 2 > d e FROM t";
            case "UUID_EQ" -> "SELECT u = v e FROM t";
            case "UUID_EQ_COMPUTED" -> "SELECT to_uuid(x % 7, -x) = u e FROM t";
            case "LONG256_EQ" -> "SELECT w = z e FROM t";
            case "ARRAY_SUBSCRIPT" -> "SELECT a[2] e FROM t";
            case "ARRAY_SUBSCRIPT_COMPUTED" -> "SELECT (a * 2)[2] e FROM t";
            case "GEOHASH_CASE" -> "SELECT CASE WHEN x % 2 = 0 THEN g END e FROM t";
            default -> throw new IllegalArgumentException(shape);
        };
    }
}
