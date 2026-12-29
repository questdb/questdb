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
 * Reads a SAMPLE BY that selects a value computed from its bucket: local time repeats an hour when the clocks go back,
 * so its rows are sorted, while a constant shift keeps the order of the buckets.
 */
@State(Scope.Benchmark)
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.MILLISECONDS)
@Warmup(iterations = 3, time = 1)
@Measurement(iterations = 5, time = 1)
@Fork(1)
public class SampleByShiftedBucketBenchmark {
    @Param({"local_time", "constant_shift"})
    public String bucket;
    // The LIMIT of the query, 0 for none.
    @Param({"0", "10"})
    public int limit;
    @Param({"5000000"})
    public int rowCount;
    @Param({"1", "10", "60"})
    public int rowsPerBucket;
    @Param({"first_observation", "sub_query"})
    public String shape;
    private SqlCompiler compiler;
    private SqlExecutionContextImpl context;
    private CairoEngine engine;
    private RecordCursorFactory factory;
    private Path root;

    @Benchmark
    public void read(Blackhole blackhole) throws Exception {
        try (RecordCursor cursor = factory.getCursor(context)) {
            final Record record = cursor.getRecord();
            while (cursor.hasNext()) {
                blackhole.consume(record.getTimestamp(0));
                blackhole.consume(record.getLong(1));
            }
        }
    }

    @Setup
    public void setUp() throws Exception {
        root = Files.createTempDirectory("sample-by-shifted-bucket-");
        try {
            final DefaultCairoConfiguration configuration = new DefaultCairoConfiguration(root.toString());
            engine = new CairoEngine(configuration);
            context = new SqlExecutionContextImpl(engine, 1)
                    .with(configuration.getFactoryProvider().getSecurityContextFactory().getRootContext());
            compiler = engine.getSqlCompiler();
            engine.execute("CREATE TABLE trades AS (SELECT timestamp_sequence('2024-01-01'::TIMESTAMP, 1_000_000L) ts, x % 97 v FROM long_sequence("
                    + rowCount + ")) TIMESTAMP(ts) PARTITION BY DAY", context);
            final String timestamp = switch (bucket) {
                case "constant_shift" -> "dateadd('h', -5, ts)";
                case "local_time" -> "to_timezone(ts, 'Europe/Berlin')";
                default -> throw new IllegalArgumentException("unknown bucket: " + bucket);
            };
            final String source = switch (shape) {
                case "first_observation" -> "trades SAMPLE BY " + rowsPerBucket + "s ALIGN TO FIRST OBSERVATION";
                case "sub_query" -> "(SELECT * FROM trades WHERE v >= 0) SAMPLE BY " + rowsPerBucket + "s";
                default -> throw new IllegalArgumentException("unknown shape: " + shape);
            };
            factory = compiler.compile("SELECT " + timestamp + " ts, sum(v) s FROM " + source + (limit > 0 ? " LIMIT " + limit : ""), context)
                    .getRecordCursorFactory();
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
}
