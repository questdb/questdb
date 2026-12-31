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
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.mp.WorkerPool;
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
 * Times a parallel keyed GROUP BY over mode():
 * <ul>
 *     <li>{@code double}: mode() over DOUBLE values, the per-row cost of computing the map key;</li>
 *     <li>{@code sparseLong}: mode() over a LONG column that is NULL on 9 rows in 10, so many partial
 *     results that meet in merge() saw only NULLs;</li>
 *     <li>{@code nullLong}: mode() over a LONG column that is NULL throughout, so every merge meets two
 *     partials that saw only NULLs.</li>
 * </ul>
 * The VARCHAR and STRING variants share the merge() path of the LONG one.
 */
@State(Scope.Benchmark)
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.MILLISECONDS)
@Warmup(iterations = 5, time = 2)
@Measurement(iterations = 10, time = 2)
@Fork(1)
public class ModeGroupByBenchmark {
    @Param({"double", "sparseLong", "nullLong"})
    public String column;
    @Param({"100000"})
    public int keyCount;
    @Param({"10000000"})
    public int rowCount;
    @Param({"4"})
    public int workers;
    private SqlCompiler compiler;
    private SqlExecutionContextImpl context;
    private CairoEngine engine;
    private RecordCursorFactory factory;
    private Path root;
    private WorkerPool workerPool;

    @Benchmark
    public void groupBy(Blackhole blackhole) throws Exception {
        try (RecordCursor cursor = factory.getCursor(context)) {
            final Record record = cursor.getRecord();
            while (cursor.hasNext()) {
                blackhole.consume(record.getLong(0));
            }
        }
    }

    @Setup
    public void setUp() throws Exception {
        root = Files.createTempDirectory("mode-group-by-");
        final DefaultCairoConfiguration configuration = new DefaultCairoConfiguration(root.toString());
        engine = new CairoEngine(configuration);
        workerPool = new WorkerPool(() -> workers);
        WorkerPoolUtils.setupQueryJobs(workerPool, engine);
        workerPool.start();
        context = new SqlExecutionContextImpl(engine, workers)
                .with(configuration.getFactoryProvider().getSecurityContextFactory().getRootContext());
        compiler = engine.getSqlCompiler();
        engine.execute("CREATE TABLE t AS ("
                + "SELECT x % " + keyCount + " k, "
                + "rnd_int(0, 100, 0)::DOUBLE d, "
                + "CASE WHEN x % 10 = 0 THEN x % 7 END sparse_l, "
                + "NULL::LONG null_l, "
                + "timestamp_sequence(0, 1_000L) ts "
                + "FROM long_sequence(" + rowCount + ")) TIMESTAMP(ts) PARTITION BY DAY", context);
        final String argument = switch (column) {
            case "double" -> "d";
            case "sparseLong" -> "sparse_l";
            default -> "null_l";
        };
        factory = compiler.compile("SELECT k, mode(" + argument + ") FROM t", context).getRecordCursorFactory();
    }

    @TearDown
    public void tearDown() throws Exception {
        factory = Misc.free(factory);
        workerPool.halt();
        compiler = Misc.free(compiler);
        context = Misc.free(context);
        engine = Misc.free(engine);
        try (var paths = Files.walk(root)) {
            for (Path path : paths.sorted(Comparator.reverseOrder()).toList()) {
                Files.deleteIfExists(path);
            }
        }
    }
}
