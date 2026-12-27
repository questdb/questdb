/*******************************************************************************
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
import io.questdb.cairo.wal.ApplyWal2TableJob;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.std.Misc;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Level;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.TearDown;
import org.openjdk.jmh.annotations.Warmup;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Comparator;
import java.util.concurrent.TimeUnit;

/** Time the apply of one late batch over four daily partitions, with the owner draining its own O3 tasks. */
@State(Scope.Thread)
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.MICROSECONDS)
@Warmup(iterations = 3, time = 1)
@Measurement(iterations = 5, time = 1)
@Fork(value = 1, jvmArgsAppend = "--add-exports=java.base/jdk.internal.vm=ALL-UNNAMED")
public class O3WalApplyBenchmark {
    private SqlExecutionContextImpl context;
    private CairoEngine engine;
    private ApplyWal2TableJob job;
    private Path root;

    @Benchmark
    public void apply() {
        job.drain(0);
    }

    @Setup(Level.Invocation)
    public void prepareBatch() throws Exception {
        engine.execute("TRUNCATE TABLE trades", context);
        engine.execute("INSERT INTO trades SELECT x, timestamp_sequence(0, 8_640_000L) FROM long_sequence(40_000)", context);
        job.drain(0);
        engine.execute("INSERT INTO trades SELECT x, timestamp_sequence(1, 86_400_000L) FROM long_sequence(4_000)", context);
    }

    @Setup
    public void setUp() throws Exception {
        root = Files.createTempDirectory("o3-wal-apply-");
        final var configuration = new DefaultCairoConfiguration(root.toString());
        engine = new CairoEngine(configuration);
        context = new SqlExecutionContextImpl(engine, 1)
                .with(configuration.getFactoryProvider().getSecurityContextFactory().getRootContext());
        job = new ApplyWal2TableJob(engine, 1);
        engine.execute("CREATE TABLE trades (v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL", context);
    }

    @TearDown
    public void tearDown() throws Exception {
        job = Misc.free(job);
        context = Misc.free(context);
        engine = Misc.free(engine);
        try (var paths = Files.walk(root)) {
            for (Path path : paths.sorted(Comparator.reverseOrder()).toList()) {
                Files.deleteIfExists(path);
            }
        }
    }

    @TearDown(Level.Iteration)
    public void verifyBatch() throws Exception {
        try (var factory = engine.select("SELECT count() FROM trades", context); var cursor = factory.getCursor(context)) {
            if (!cursor.hasNext() || cursor.getRecord().getLong(0) != 44_000 || cursor.hasNext()) {
                throw new IllegalStateException("WAL apply did not commit the full late batch");
            }
        }
    }
}
