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
 * {@code SYMBOL} column across four workloads:
 * <ul>
 *     <li>{@code steady_10k}: 10,000 distinct symbols in the refreshed hour, warm cache;</li>
 *     <li>{@code steady_200k}: 200,000 distinct symbols in the refreshed hour, warm cache;</li>
 *     <li>{@code evicting_200k}: 200,000 distinct symbols with a 256 KiB per-column cap
 *     (32,768 slots, forcing continuous 8-way LRU eviction);</li>
 *     <li>{@code cold_10k}: 10,000 brand-new unseen symbols per invocation in a new hour bucket
 *     (0% cache hits, worst-case miss path).</li>
 * </ul>
 * Set {@code isCacheEnabled=false} to compare against the disabled (text-lookup) path.
 */
@State(Scope.Benchmark)
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.MILLISECONDS)
@Warmup(iterations = 3, time = 2)
@Measurement(iterations = 5, time = 2)
@Fork(value = 1, jvmArgsAppend = {"--add-opens=java.base/java.lang=ALL-UNNAMED", "--add-exports=java.base/jdk.internal.vm=ALL-UNNAMED"})
public class MatViewSymbolTranslationBenchmark {
    private static final long HOUR_MICROS = 3_600_000_000L;
    // 2024-01-01T00:00:00Z
    private static final long START_MICROS = 1_704_067_200_000_000L;

    @Param({"false", "true"})
    public boolean isCacheEnabled;

    @Param({"steady_10k", "steady_200k", "evicting_200k", "cold_10k"})
    public String workload;

    private long coldBatch;
    private SqlExecutionContext context;
    private Path dbRoot;
    private CairoEngine engine;
    private MatViewRefreshJob refreshJob;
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
            coldBatch++;
            final long bucketStart = START_MICROS + coldBatch * HOUR_MICROS;
            final long keyBase = coldBatch * 10_000L;
            engine.execute(
                    "INSERT INTO base SELECT " +
                            "(" + bucketStart + " + x)::timestamp, " +
                            "'c_' || (" + keyBase + " + x), " +
                            "x::double " +
                            "FROM long_sequence(10_000)",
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
        } else if ("evicting_200k".equals(workload)) {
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

        final int initialSymbols = switch (workload) {
            case "steady_10k", "cold_10k" -> 10_000;
            case "steady_200k", "evicting_200k" -> 200_000;
            default -> throw new IllegalArgumentException("unknown workload: " + workload);
        };
        final int capacity = "cold_10k".equals(workload) ? 16_777_216 : 262_144;

        engine.execute(
                "CREATE TABLE base (ts TIMESTAMP, sym SYMBOL CAPACITY " + capacity + ", price DOUBLE) " +
                        "TIMESTAMP(ts) PARTITION BY DAY WAL",
                context
        );
        engine.execute(
                "INSERT INTO base SELECT " +
                        "(" + START_MICROS + " + x)::timestamp, " +
                        "'s_' || x, " +
                        "x::double " +
                        "FROM long_sequence(" + initialSymbols + ")",
                context
        );
        drainWal();

        engine.execute(
                "CREATE MATERIALIZED VIEW mv (ts TIMESTAMP, sym SYMBOL CAPACITY " + capacity + ", total DOUBLE) AS (" +
                        "SELECT ts, sym, sum(price) AS total FROM base SAMPLE BY 1h" +
                        ") TIMESTAMP(ts) PARTITION BY DAY",
                context
        );
        // Initial build commits view symbols; releaseIdleWalWriters() closes the view's WalWriter so the
        // next refresh reopens it with initialSymbolCount == initialSymbols, then two follow-up refreshes
        // warm the translation cache.
        refresh();
        drainWal();
        engine.releaseIdleWalWriters();
        for (int i = 0; i < 2; i++) {
            engine.execute("INSERT INTO base VALUES ('2024-01-01T00:40:00.000000Z', 's_1', 1.0)", context);
            drainWal();
            refresh();
            drainWal();
        }
        coldBatch = 0;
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

    private void drainWal() {
        //noinspection StatementWithEmptyBody
        while (walApplyJob.run()) ;
        if (new CheckWalTransactionsJob(engine).run()) {
            //noinspection StatementWithEmptyBody
            while (walApplyJob.run()) ;
        }
    }
}
