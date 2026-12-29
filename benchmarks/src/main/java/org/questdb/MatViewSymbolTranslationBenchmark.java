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
import io.questdb.cairo.CommitMode;
import io.questdb.cairo.DefaultCairoConfiguration;
import io.questdb.cairo.mv.MatViewRefreshJob;
import io.questdb.cairo.wal.ApplyWal2TableJob;
import io.questdb.cairo.wal.CheckWalTransactionsJob;
import io.questdb.cairo.wal.WalPurgeJob;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.log.LogFactory;
import io.questdb.std.Numbers;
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
 * Measures incremental refresh of a {@code SAMPLE BY 1h} materialized view grouped by a
 * {@code SYMBOL} column across seven workloads:
 * <ul>
 *     <li>{@code steady_10k}: 10,000 distinct symbols in the refreshed hour, warm cache;</li>
 *     <li>{@code steady_200k}: 200,000 distinct symbols in the refreshed hour, warm cache;</li>
 *     <li>{@code evicting_200k}: 200,000 distinct symbols with a 256 KiB per-column cap
 *     (32,768 slots, forcing continuous 32-way eviction), each read once per refresh;</li>
 *     <li>{@code evicting_repeats_50k}: 50,000 distinct symbols in each of 20 refreshed hours with the same cap, so
 *     that the refresh reads every symbol 20 times;</li>
 *     <li>{@code cold_10k}: 10,000 brand-new unseen symbols per invocation in a new hour bucket
 *     (0% cache hits, every symbol new to the view);</li>
 *     <li>{@code first_1k} and {@code first_10k}: the first refresh of a new view, with 1,000 distinct symbols in
 *     each of 1,000 hours, and 10,000 in each of 100, and names of 61 to 65 chars. The view has not committed any
 *     symbols, so the cache cannot keep them and {@code isCacheEnabled} makes no difference.</li>
 * </ul>
 * Set {@code isCacheEnabled=false} to compare against the path without a cache. It resolves symbols from their text, but
 * only once or twice per refresh, so the workloads that repeat symbols within a refresh look up few of their rows.
 */
@State(Scope.Benchmark)
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.MILLISECONDS)
@Warmup(iterations = 3, time = 2)
@Measurement(iterations = 5, time = 2)
@Fork(value = 1, jvmArgsAppend = {"--add-opens=java.base/java.lang=ALL-UNNAMED", "--add-exports=java.base/jdk.internal.vm=ALL-UNNAMED"})
public class MatViewSymbolTranslationBenchmark {
    private static final long HOUR_MICROS = 3_600_000_000L;
    private static final int LARGE_REFRESH_ROWS = 1_000_000;
    private static final String LONG_NAME_PREFIX = "x".repeat(60);
    // 2024-01-01T00:00:00Z
    private static final long START_MICROS = 1_704_067_200_000_000L;

    @Param({"false", "true"})
    public boolean isCacheEnabled;

    @Param({"steady_10k", "steady_200k", "evicting_200k", "evicting_repeats_50k", "cold_10k", "first_1k", "first_10k"})
    public String workload;

    private SqlExecutionContext context;
    private Path dbRoot;
    private CairoEngine engine;
    private boolean isColdSeeded;
    private MatViewRefreshJob refreshJob;
    private int refreshedHours;
    private int symbolCapacity;
    private int symbols;
    private ApplyWal2TableJob walApplyJob;

    public static void main(String[] args) throws RunnerException {
        final Options opt = new OptionsBuilder()
                .include(MatViewSymbolTranslationBenchmark.class.getSimpleName())
                .build();
        new Runner(opt).run();
    }

    @TearDown(Level.Invocation)
    public void applyViewWal() {
        drainWal();
    }

    @Setup(Level.Invocation)
    public void prepareRefresh() throws SqlException {
        if ("cold_10k".equals(workload)) {
            if (isColdSeeded) {
                // Reset base and view on each invocation so every cold_10k measurement runs against the
                // same dictionary size and single-day partition without cross-invocation drift.
                engine.execute("DROP MATERIALIZED VIEW mv", context);
                engine.execute("DROP TABLE base", context);
                drainWal();
                purgeWal();
                seedBaseAndWarmView();
            }
            isColdSeeded = true;
            final long bucketStart = START_MICROS + HOUR_MICROS;
            engine.execute(
                    "INSERT INTO base SELECT " +
                            "(" + bucketStart + " + x)::timestamp, " +
                            "'c_' || x, " +
                            "x::double " +
                            "FROM long_sequence(10_000)",
                    context
            );
        } else if (isFirstRefresh()) {
            // Replace the view, so that every invocation is a first refresh and the dropped views leave no files.
            engine.execute("DROP MATERIALIZED VIEW mv", context);
            drainWal();
            purgeWal();
            createView();
        } else if (refreshedHours > 1) {
            // Append 1 row into each hour to trigger full recomputation of all hours.
            engine.execute(
                    "INSERT INTO base SELECT " +
                            "(" + (START_MICROS + HOUR_MICROS / 2) + " + (x - 1) * " + HOUR_MICROS + ")::timestamp, " +
                            "'s_1', " +
                            "1.0 " +
                            "FROM long_sequence(" + refreshedHours + ")",
                    context
            );
        } else {
            // Append 1 row into hour 0 to trigger full recomputation of all distinct symbols in hour 0.
            engine.execute(
                    "INSERT INTO base VALUES ('2024-01-01T00:50:00.000000Z', 's_1', 1.0)",
                    context
            );
        }
        drainWal();
    }

    @Benchmark
    public boolean refresh() {
        boolean isRefreshed = false;
        while (refreshJob.run()) {
            isRefreshed = true;
        }
        return isRefreshed;
    }

    @Setup(Level.Trial)
    public void setUp() throws Exception {
        dbRoot = Files.createTempDirectory("mvSymTransBench-");
        final Path confDir = dbRoot.resolve("conf");
        Files.createDirectories(confDir);
        Files.writeString(
                confDir.resolve("log.conf"),
                """
                        writers=stdout
                        w.stdout.class=io.questdb.log.LogConsoleWriter
                        w.stdout.level=ERROR
                        """
        );
        LogFactory.configureRootDir(dbRoot.toString());
        final long columnMaxBytes;
        if (!isCacheEnabled) {
            columnMaxBytes = 0;
        } else if (workload.startsWith("evicting_")) {
            columnMaxBytes = 256L * 1024L;
        } else {
            columnMaxBytes = 64L * Numbers.SIZE_1MB;
        }
        final CairoConfiguration configuration = new DefaultCairoConfiguration(dbRoot.toString()) {
            @Override
            public int getCommitMode() {
                return CommitMode.NOSYNC;
            }

            @Override
            public long getMatViewSymbolTranslationCacheColumnMaxSize() {
                return columnMaxBytes;
            }

            @Override
            public long getWalSegmentRolloverRowCount() {
                // Keep WAL writers on one segment during measured iterations to avoid disk segment-creation noise.
                return 100_000_000L;
            }
        };
        engine = new CairoEngine(configuration);
        engine.load();
        context = new SqlExecutionContextImpl(engine, 1).with(
                configuration.getFactoryProvider().getSecurityContextFactory().getRootContext(),
                null,
                null,
                -1,
                null
        );
        refreshJob = new MatViewRefreshJob(0, engine, 1);
        walApplyJob = new ApplyWal2TableJob(engine, 0);

        symbols = switch (workload) {
            case "steady_10k", "cold_10k", "first_10k" -> 10_000;
            case "first_1k" -> 1_000;
            case "evicting_repeats_50k" -> 50_000;
            case "steady_200k", "evicting_200k" -> 200_000;
            default -> throw new IllegalArgumentException("unknown workload: " + workload);
        };
        refreshedHours = isFirstRefresh() || "evicting_repeats_50k".equals(workload) ? LARGE_REFRESH_ROWS / symbols : 1;
        symbolCapacity = 262_144;
        isColdSeeded = false;
        seedBaseAndWarmView();
    }

    @TearDown(Level.Trial)
    public void tearDown() throws IOException {
        refreshJob.close();
        walApplyJob.close();
        context.close();
        engine.close();
        deleteRecursively(dbRoot);
        LogFactory.haltInstance();
    }

    private static void deleteRecursively(Path dir) throws IOException {
        if (!Files.exists(dir)) {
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

    private void createView() throws SqlException {
        engine.execute(
                "CREATE MATERIALIZED VIEW mv (ts TIMESTAMP, sym SYMBOL CAPACITY " + symbolCapacity + ", total DOUBLE) AS (" +
                        "SELECT ts, sym, sum(price) AS total FROM base SAMPLE BY 1h" +
                        ") TIMESTAMP(ts) PARTITION BY DAY",
                context
        );
    }

    private void drainWal() {
        //noinspection StatementWithEmptyBody
        while (walApplyJob.run()) ;
        if (new CheckWalTransactionsJob(engine).run()) {
            //noinspection StatementWithEmptyBody
            while (walApplyJob.run()) ;
        }
    }

    private boolean isFirstRefresh() {
        return workload.startsWith("first_");
    }

    private void purgeWal() {
        engine.releaseInactive();
        try (WalPurgeJob walPurgeJob = new WalPurgeJob(engine)) {
            walPurgeJob.drain(0);
        }
    }

    private void seedBaseAndWarmView() throws SqlException {
        engine.execute(
                "CREATE TABLE base (ts TIMESTAMP, sym SYMBOL CAPACITY " + symbolCapacity + ", price DOUBLE) " +
                        "TIMESTAMP(ts) PARTITION BY DAY WAL",
                context
        );
        engine.execute(
                "INSERT INTO base SELECT " +
                        "(" + START_MICROS + " + ((x - 1) / " + symbols + ") * " + HOUR_MICROS + " + x)::timestamp, " +
                        "'" + (isFirstRefresh() ? LONG_NAME_PREFIX : "s_") + "' || ((x - 1) % " + symbols + " + 1), " +
                        "x::double " +
                        "FROM long_sequence(" + (long) symbols * refreshedHours + ")",
                context
        );
        drainWal();
        createView();
        // The initial build leaves the view's WalWriter on its first segment.
        refresh();
        drainWal();
        if (isFirstRefresh()) {
            return;
        }
        // The initial build commits view symbols; releaseIdleWalWriters() closes the view's WalWriter so the
        // next refresh reopens it with initialSymbolCount == initialSymbols, then two follow-up refreshes
        // warm the translation cache.
        engine.releaseIdleWalWriters();
        for (int i = 0; i < 2; i++) {
            engine.execute("INSERT INTO base VALUES ('2024-01-01T00:40:00.000000Z', 's_1', 1.0)", context);
            drainWal();
            refresh();
            drainWal();
        }
    }
}
