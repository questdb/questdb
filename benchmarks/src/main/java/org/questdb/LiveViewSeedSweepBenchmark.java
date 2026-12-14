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
import io.questdb.cairo.lv.LiveViewInstance;
import io.questdb.cairo.lv.LiveViewRefreshJob;
import io.questdb.cairo.lv.LiveViewState;
import io.questdb.cairo.wal.ApplyWal2TableJob;
import io.questdb.cairo.wal.CheckWalTransactionsJob;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.datetime.microtime.Micros;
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
import java.nio.file.FileVisitResult;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.SimpleFileVisitor;
import java.nio.file.attribute.BasicFileAttributes;
import java.util.concurrent.TimeUnit;

/**
 * The initial seed of a live view created over a base that already holds its rows: the sweep
 * that reads them in turns of {@code cairo.live.view.checkpoint.rows} rows, each turn picking the
 * scan up where the turn before it stopped. A WHERE that the scan pushes down to the row groups of
 * parquet partitions had it skip pruned rows one by one, so a turn that skipped every row the
 * sweep had consumed paid for the whole swept prefix again.
 * <p>
 * Each iteration builds a fresh base of {@code rows} rows over ten days, 100 keys, half of them
 * passing {@code WHERE x > 0}, and converts all but the newest day to parquet when the format is
 * PARQUET. FILTERED_TIES puts each day's rows on one timestamp instead, under
 * {@code WHERE x * 2 > 0}, which passes the same rows and which the scan cannot push down: a turn
 * that found where the turn before it stopped by running the filter again over the rows at that
 * timestamp paid for the whole tie group read so far. PUSHDOWN_TIES puts them on one timestamp
 * under {@code WHERE x > 0}, which the scan pushes down to the parquet row groups and prunes none
 * of: a turn that skipped the rows at that timestamp one by one paid for the whole tie group read
 * so far. The measured call creates the view and drives its seed to completion. The scenario
 * reads {@code format:filter:rows:turnRows}.
 * <pre>
 * mvn -pl benchmarks -am package -o -DskipTests
 * java --enable-native-access=ALL-UNNAMED \
 *      --add-exports=java.base/jdk.internal.vm=ALL-UNNAMED \
 *      -cp benchmarks/target/benchmarks.jar org.questdb.LiveViewSeedSweepBenchmark
 * </pre>
 */
@State(Scope.Thread)
@BenchmarkMode(Mode.SingleShotTime)
@OutputTimeUnit(TimeUnit.MILLISECONDS)
@Warmup(iterations = 1)
@Measurement(iterations = 3)
@Fork(value = 1, jvmArgsAppend = {"--add-exports=java.base/jdk.internal.vm=ALL-UNNAMED", "--enable-native-access=ALL-UNNAMED"})
public class LiveViewSeedSweepBenchmark {
    // 2026-01-01T00:00:00Z
    private static final long DAY_ZERO_MICROS = 1_767_225_600_000_000L;
    private static final int DAYS = 10;
    private static final String SELECT = "SELECT ts, sym, x, sum(x) OVER (PARTITION BY sym ORDER BY ts "
            + "ROWS BETWEEN 2 PRECEDING AND CURRENT ROW) s FROM base";
    @Param({
            "PARQUET:FILTERED:2000000:10000",
            "PARQUET:FILTERED:4000000:10000",
            "PARQUET:UNFILTERED:2000000:10000",
            "NATIVE:FILTERED:2000000:10000",
            "NATIVE:UNFILTERED:2000000:10000",
            "PARQUET:FILTERED_TIES:2000000:10000",
            "NATIVE:FILTERED_TIES:2000000:10000",
            "PARQUET:PUSHDOWN_TIES:2000000:10000",
            "PARQUET:PUSHDOWN_TIES:4000000:10000"
    })
    public String scenario;
    private CairoEngine engine;
    private LiveViewRefreshJob job;
    private Path root;
    private SqlExecutionContext sqlCtx;
    // The view's WHERE clause, empty for an unfiltered view.
    private String where;

    public static void main(String[] args) throws RunnerException {
        final Options opt = new OptionsBuilder()
                .include(LiveViewSeedSweepBenchmark.class.getSimpleName())
                .build();
        new Runner(opt).run();
    }

    @Benchmark
    public long seed() throws SqlException {
        execute("CREATE LIVE VIEW lv FLUSH EVERY 100ms START FROM BEGINNING AS " + SELECT + where);
        final LiveViewInstance instance = engine.getLiveViewRegistry().getViewInstance("lv");
        for (int i = 0; i < 1_000_000; i++) {
            if (instance.getStateReader().getSeedState() != LiveViewState.SEED_STATE_SEEDING) {
                return instance.getLvRowsTotal();
            }
            // Each pass takes one turn; the cadence is a wall-clock policy the seed does not wait on.
            instance.setLastFlushTimeUs(Numbers.LONG_NULL);
            job.run();
            drainWal();
        }
        throw new IllegalStateException("live view seed did not complete");
    }

    @Setup(Level.Iteration)
    public void setUp() throws Exception {
        final String[] parts = scenario.split(":");
        final boolean isParquet = "PARQUET".equals(parts[0]);
        final boolean isTied = "FILTERED_TIES".equals(parts[1]) || "PUSHDOWN_TIES".equals(parts[1]);
        where = switch (parts[1]) {
            case "FILTERED", "PUSHDOWN_TIES" -> " WHERE x > 0";
            case "FILTERED_TIES" -> " WHERE x * 2 > 0";
            default -> "";
        };
        final long rows = Long.parseLong(parts[2]);
        final long turnRows = Long.parseLong(parts[3]);
        root = Files.createTempDirectory("lv-seed-sweep-");
        final CairoConfiguration configuration = new DefaultCairoConfiguration(root.toString()) {
            @Override
            public long getLiveViewCheckpointRows() {
                return turnRows;
            }

            @Override
            public long getLiveViewRefreshTurnMaxDurationMicros() {
                // Turns end on their row budget alone, so every scenario takes the same turns.
                return Long.MAX_VALUE;
            }

            @Override
            public boolean isDevModeEnabled() {
                return true;
            }
        };
        engine = new CairoEngine(configuration);
        engine.load();
        sqlCtx = new SqlExecutionContextImpl(engine, 1).with(
                configuration.getFactoryProvider().getSecurityContextFactory().getRootContext(),
                null, null, -1, null
        );
        execute("CREATE TABLE base (ts TIMESTAMP, sym SYMBOL, x DOUBLE) TIMESTAMP(ts) PARTITION BY DAY WAL");
        final String ts = isTied
                ? DAY_ZERO_MICROS + " + (x - 1) / " + (rows / DAYS) + " * " + Micros.DAY_MICROS
                : DAY_ZERO_MICROS + " + x * " + (DAYS * Micros.DAY_MICROS / rows);
        execute("INSERT INTO base SELECT (" + ts + ")::timestamp,"
                + " ('s' || (x % 100))::symbol, CASE WHEN x % 2 = 0 THEN 1.0 ELSE -1.0 END FROM long_sequence(" + rows + ")");
        drainWal();
        if (isParquet) {
            execute("ALTER TABLE base CONVERT PARTITION TO PARQUET WHERE ts < " + (DAY_ZERO_MICROS + (DAYS - 1) * Micros.DAY_MICROS));
            drainWal();
        }
        job = new LiveViewRefreshJob(0, engine, 1);
    }

    @TearDown(Level.Iteration)
    public void tearDown() throws IOException {
        job = Misc.free(job);
        engine = Misc.free(engine);
        deleteRecursively(root);
    }

    private static void deleteRecursively(Path dir) throws IOException {
        if (dir == null || !Files.exists(dir)) {
            return;
        }
        Files.walkFileTree(dir, new SimpleFileVisitor<>() {
            @Override
            public FileVisitResult postVisitDirectory(Path d, IOException exc) throws IOException {
                Files.delete(d);
                return FileVisitResult.CONTINUE;
            }

            @Override
            public FileVisitResult visitFile(Path file, BasicFileAttributes attrs) throws IOException {
                Files.delete(file);
                return FileVisitResult.CONTINUE;
            }
        });
    }

    private void drainWal() {
        try (ApplyWal2TableJob walApplyJob = new ApplyWal2TableJob(engine, 0)) {
            while (walApplyJob.run()) {
                // drain
            }
            if (new CheckWalTransactionsJob(engine).run()) {
                while (walApplyJob.run()) {
                    // drain
                }
            }
        }
    }

    private void execute(String sql) throws SqlException {
        engine.execute(sql, sqlCtx);
    }
}
