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
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.std.Misc;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OperationsPerInvocation;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.TearDown;
import org.openjdk.jmh.annotations.Warmup;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Comparator;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;

/**
 * Cost per row of a compiled CASE projection. The dynamic case keeps both branches.
 */
@State(Scope.Thread)
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.NANOSECONDS)
@Warmup(iterations = 3, time = 1)
@Measurement(iterations = 5, time = 1)
@Fork(1)
public class CaseFoldingBenchmark {
    private static final int ROWS = 100_000;
    @Param({"array", "constant", "false", "mixed", "dynamic"})
    public String shape;
    private SqlExecutionContext context;
    private CairoEngine engine;
    private RecordCursorFactory factory;
    private Path root;

    @Benchmark
    @OperationsPerInvocation(ROWS)
    public long project() throws SqlException {
        long sum = 0;
        try (RecordCursor cursor = factory.getCursor(context)) {
            final Record record = cursor.getRecord();
            while (cursor.hasNext()) {
                sum += record.getLong(0);
            }
        }
        return sum;
    }

    @Setup
    public void setUp() throws Exception {
        root = Files.createTempDirectory("case-folding-");
        final DefaultCairoConfiguration configuration = new DefaultCairoConfiguration(root.toString());
        engine = new CairoEngine(configuration);
        context = new SqlExecutionContextImpl(engine, 1)
                .with(configuration.getFactoryProvider().getSecurityContextFactory().getRootContext());
        final String expression = switch (shape) {
            case "array" -> "CASE array_cum_sum(ARRAY[x::DOUBLE]) WHEN ARRAY[[1.0]] THEN 0 ELSE x END";
            case "constant" -> "CASE 1 WHEN 2 THEN x ELSE 7 END";
            case "false" -> "CASE WHEN false THEN x WHEN false THEN x + 1 ELSE 7 END";
            case "mixed" -> "CASE WHEN false THEN x + 1 WHEN x % 2 = 0 THEN x WHEN true THEN 7 ELSE x - 1 END";
            case "dynamic" -> "CASE WHEN x % 2 = 0 THEN x ELSE 7 END";
            default -> throw new IllegalArgumentException(shape);
        };
        factory = engine.select("SELECT " + expression + " FROM long_sequence(" + ROWS + ")", context);
    }

    @TearDown
    public void tearDown() throws Exception {
        factory = Misc.free(factory);
        engine = Misc.free(engine);
        try (Stream<Path> paths = Files.walk(root)) {
            for (Path path : paths.sorted(Comparator.reverseOrder()).toList()) {
                Files.delete(path);
            }
        }
    }
}
