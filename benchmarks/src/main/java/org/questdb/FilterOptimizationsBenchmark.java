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
import io.questdb.cairo.SqlJitMode;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.log.LogFactory;
import io.questdb.mp.WorkerPool;
import io.questdb.mp.WorkerPoolConfiguration;
import io.questdb.mp.WorkerPoolMode;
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
import org.openjdk.jmh.runner.Runner;
import org.openjdk.jmh.runner.RunnerException;
import org.openjdk.jmh.runner.options.Options;
import org.openjdk.jmh.runner.options.OptionsBuilder;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Comparator;
import java.util.concurrent.TimeUnit;

/**
 * Benchmarks Tier 1 filter execution optimizations:
 * - #8: discard-resize of filter row-id lists across growing frames (jit_growing_frames)
 * - #21: batched dispatch for LIMIT / negative LIMIT scans (limit_early, limit_sparse,
 * limit_large, neg_limit_early); over 16 and 32 frames of 100k rows: a sparse LIMIT whose
 * matches lie in the last frame (limit_sparse_16f, limit_sparse_32f, and their VARCHAR LIKE
 * forms limit_sparse_like_16f, limit_sparse_like_32f), a LIMIT that frame 0 half meets and
 * the last frame meets (limit_half_16f, limit_half_32f, limit_half_like_16f,
 * limit_half_like_32f), a LIMIT -N whose matches lie in the frame the backward scan reaches
 * last (neg_limit_sparse_16f), and the 16-frame JIT rows at dispatch limit 16 instead of the
 * worker count, 8 (limit_sparse_16f_dl16, limit_half_16f_dl16)
 * - outer LIMIT over a filter, which stays above the Async Filter, over 16 and 32 frames of
 * 100k rows: a LIMIT that frame 0 meets (outer_limit_early_32f, outer_limit_early_like_16f),
 * LIMIT 0 (outer_limit_zero_32f), a LIMIT whose matches lie in the last frame
 * (outer_limit_sparse_32f), a later page of LIMIT lo, hi (outer_limit_page_32f) and a LIMIT
 * used as a row cap over a full scan (outer_limit_cap_32f)
 * - #3.1: static filter condition ordering (order_q21_clustered, order_q21_uniform, order_q22)
 * - #25: SWAR LIKE '%const%' rare-byte anchor and overlapping tail (like_dot_google,
 * like_google, like_1b, like_short_str)
 * - #27: AVX2 to_bits16 VEX fix on SHORT columns (jit_short_avx2)
 */
@State(Scope.Benchmark)
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.MILLISECONDS)
@Warmup(iterations = 3, time = 1)
@Measurement(iterations = 5, time = 1)
@Fork(value = 1, jvmArgsAppend = {
        "--add-exports=java.base/jdk.internal.vm=ALL-UNNAMED",
        "--sun-misc-unsafe-memory-access=allow",
        "--enable-native-access=ALL-UNNAMED"
})
public class FilterOptimizationsBenchmark {

    @Param({
            "jit_growing_frames",
            "limit_early",
            "limit_sparse",
            "limit_large",
            "neg_limit_early",
            "limit_sparse_16f",
            "limit_sparse_32f",
            "limit_sparse_like_16f",
            "limit_sparse_like_32f",
            "limit_half_16f",
            "limit_half_32f",
            "limit_half_like_16f",
            "limit_half_like_32f",
            "neg_limit_sparse_16f",
            "limit_sparse_16f_dl16",
            "limit_half_16f_dl16",
            "outer_limit_early_32f",
            "outer_limit_early_like_16f",
            "outer_limit_zero_32f",
            "outer_limit_sparse_32f",
            "outer_limit_page_32f",
            "outer_limit_cap_32f",
            "order_q21_clustered",
            "order_q21_uniform",
            "order_q22",
            "like_dot_google",
            "like_google",
            "like_1b",
            "like_short_str",
            "jit_short_avx2"
    })
    public String workload;

    private SqlCompiler compiler;
    private SqlExecutionContextImpl context;
    private CairoEngine engine;
    private RecordCursorFactory factory;
    private Path root;
    private WorkerPool workerPool;

    static {
        configureQuietLogging();
    }

    public static void main(String[] args) throws RunnerException {
        final Options options = new OptionsBuilder()
                .include(FilterOptimizationsBenchmark.class.getSimpleName())
                .build();
        new Runner(options).run();
    }

    @Benchmark
    public long run(Blackhole bh) throws Exception {
        long count = 0;
        try (RecordCursor cursor = factory.getCursor(context)) {
            final Record rec = cursor.getRecord();
            while (cursor.hasNext()) {
                bh.consume(rec.getLong(0));
                count++;
            }
        }
        return count;
    }

    @Setup
    public void setUp() throws Exception {
        root = Files.createTempDirectory("filter-opt-bench-");
        final int workers = 8;
        final int frameRows = switch (workload) {
            case "jit_growing_frames" -> 1_000_000;
            default -> 100_000;
        };
        final int dispatchLimit = workload.endsWith("_dl16") ? 16 : workers;
        try {
            final DefaultCairoConfiguration configuration = new DefaultCairoConfiguration(root.toString()) {
                @Override
                public int getSqlPageFrameMaxRows() {
                    return frameRows;
                }

                @Override
                public int getSqlPageFrameMinRows() {
                    return workload.equals("jit_growing_frames") ? 1_000 : frameRows;
                }

                @Override
                public int getSqlParallelFilterDispatchLimit() {
                    return dispatchLimit;
                }

                @Override
                public boolean isSqlParallelFilterEnabled() {
                    return true;
                }
            };
            engine = new CairoEngine(configuration);
            workerPool = new WorkerPool(new WorkerPoolConfiguration() {
                @Override
                public int getWorkerCount() {
                    return workers;
                }

                @Override
                public WorkerPoolMode getWorkerPoolMode() {
                    return WorkerPoolMode.FIBER_HOST;
                }
            });
            WorkerPoolUtils.setupQueryJobs(workerPool, engine, true);
            workerPool.start();
            context = new SqlExecutionContextImpl(engine, workers)
                    .with(configuration.getFactoryProvider().getSecurityContextFactory().getRootContext());
            context.setJitMode(SqlJitMode.JIT_MODE_ENABLED);
            compiler = engine.getSqlCompiler();

            switch (workload) {
                case "jit_growing_frames" -> {
                    // 24 partitions with increasing row counts (10K, 20K, ..., 240K) -> forces
                    // repeated row-id list growth across frames when JIT filtering.
                    engine.execute("CREATE TABLE t (ts TIMESTAMP, v LONG, d INT) TIMESTAMP(ts) PARTITION BY DAY", context);
                    for (int day = 1; day <= 24; day++) {
                        final int rows = day * 10_000;
                        final long baseTs = (long) day * 86_400_000_000L;
                        engine.execute(
                                "INSERT INTO t SELECT timestamp_sequence(" + baseTs + "L, 1000L), x, (x % 100)::INT FROM long_sequence(" + rows + ")",
                                context
                        );
                    }
                    factory = compiler.compile("SELECT v FROM t WHERE d = 7", context).getRecordCursorFactory();
                }
                case "limit_early", "limit_sparse", "limit_large", "neg_limit_early" -> {
                    engine.execute(
                            "CREATE TABLE t AS (SELECT timestamp_sequence('2024-01-01', 1_000L) ts, x v, (x % 31)::DOUBLE d"
                                    + " FROM long_sequence(10_000_000)) TIMESTAMP(ts) PARTITION BY DAY",
                            context
                    );
                    final String sql = switch (workload) {
                        case "limit_early" -> "SELECT v FROM t WHERE d < 3 LIMIT 10";
                        case "limit_sparse" -> "SELECT v FROM t WHERE v > 9_500_000 LIMIT 10";
                        case "limit_large" -> "SELECT v FROM t WHERE d < 30 LIMIT 500000";
                        case "neg_limit_early" -> "SELECT v FROM t WHERE d < 3 LIMIT -10";
                        default -> throw new IllegalStateException();
                    };
                    factory = compiler.compile(sql, context).getRecordCursorFactory();
                }
                case "limit_sparse_16f", "limit_sparse_32f", "limit_sparse_like_16f", "limit_sparse_like_32f",
                     "limit_half_16f", "limit_half_32f", "limit_half_like_16f", "limit_half_like_32f",
                     "neg_limit_sparse_16f", "limit_sparse_16f_dl16", "limit_half_16f_dl16", "outer_limit_early_32f",
                     "outer_limit_early_like_16f", "outer_limit_zero_32f", "outer_limit_sparse_32f",
                     "outer_limit_page_32f", "outer_limit_cap_32f" -> {
                    // A single day partition of 16 or 32 frames of 100k rows. The needle columns match in the
                    // last frame only (s_sparse), or in rows 1..5 of frame 0 too (s_half).
                    final long rowCount = (workload.contains("_32f") ? 32 : 16) * 100_000L;
                    final long lastFrameStart = rowCount - 100_000L;
                    engine.execute(
                            "CREATE TABLE t AS (SELECT timestamp_sequence('2024-01-01', 1_000L) ts, x v,"
                                    + " CASE WHEN x > " + lastFrameStart + " THEN 'needle_' || x ELSE 'hay_' || x END::VARCHAR s_sparse,"
                                    + " CASE WHEN x <= 5 OR x > " + lastFrameStart + " THEN 'needle_' || x ELSE 'hay_' || x END::VARCHAR s_half"
                                    + " FROM long_sequence(" + rowCount + ")) TIMESTAMP(ts) PARTITION BY DAY",
                            context
                    );
                    final String sql = switch (workload) {
                        case "limit_sparse_16f", "limit_sparse_32f", "limit_sparse_16f_dl16" ->
                                "SELECT v FROM t WHERE v > " + lastFrameStart + " LIMIT 10";
                        case "limit_half_16f", "limit_half_32f", "limit_half_16f_dl16" ->
                                "SELECT v FROM t WHERE v <= 5 OR v > " + lastFrameStart + " LIMIT 10";
                        case "limit_sparse_like_16f", "limit_sparse_like_32f" ->
                                "SELECT v FROM t WHERE s_sparse LIKE '%needle%' LIMIT 10";
                        case "limit_half_like_16f", "limit_half_like_32f" ->
                                "SELECT v FROM t WHERE s_half LIKE '%needle%' LIMIT 10";
                        case "neg_limit_sparse_16f" -> "SELECT v FROM t WHERE v <= 100_000 LIMIT -10";
                        case "outer_limit_early_32f" -> "SELECT * FROM (SELECT v FROM t WHERE v > 0) LIMIT 10";
                        case "outer_limit_early_like_16f" ->
                                "SELECT * FROM (SELECT v FROM t WHERE s_half LIKE '%needle%') LIMIT 5";
                        case "outer_limit_zero_32f" -> "SELECT * FROM (SELECT v FROM t WHERE v > 0) LIMIT 0";
                        case "outer_limit_sparse_32f" ->
                                "SELECT * FROM (SELECT v FROM t WHERE v > " + lastFrameStart + ") LIMIT 10";
                        case "outer_limit_page_32f" -> "SELECT v FROM t WHERE v % 100_000 = 0 LIMIT 5, 15";
                        case "outer_limit_cap_32f" ->
                                "SELECT * FROM (SELECT v FROM t WHERE v > 0) LIMIT 0, 1_000_000_000";
                        default -> throw new IllegalStateException();
                    };
                    factory = compiler.compile(sql, context).getRecordCursorFactory();
                }
                case "order_q21_clustered", "order_q21_uniform", "order_q22", "like_dot_google", "like_google",
                     "like_1b" -> {
                    engine.execute(
                            """
                                    CREATE TABLE hits AS (
                                        SELECT
                                            x::LONG id,
                                            CASE WHEN x % 5 = 0 THEN 'flights' ELSE '' END::VARCHAR search_phrase,
                                            CASE WHEN (x / 1000) % 8 = 0 THEN 'flights' ELSE '' END::VARCHAR search_phrase_clustered,
                                            CASE
                                                WHEN x % 40 = 0 THEN 'Google Search Results Page ' || x
                                                ELSE 'Новости и статьи на русском языке ' || x
                                            END::VARCHAR title,
                                            CASE
                                                WHEN x % 50 = 0 THEN 'https://news.google.com/articles/item_' || x
                                                WHEN x % 25 = 0 THEN 'https://example.org/search?q=google&id=' || x
                                                ELSE 'https://cdn.example.net/static/content/page_' || x || '/index.html'
                                            END::VARCHAR url
                                        FROM long_sequence(2_000_000)
                                    )
                                    """,
                            context
                    );
                    final String sql = switch (workload) {
                        case "order_q21_clustered" ->
                                "SELECT count() FROM hits WHERE url LIKE '%google%' AND search_phrase_clustered <> ''";
                        case "order_q21_uniform" ->
                                "SELECT count() FROM hits WHERE url LIKE '%google%' AND search_phrase <> ''";
                        case "order_q22" ->
                                "SELECT count() FROM hits WHERE url NOT LIKE '%.google.%' AND title LIKE '%Google%' AND search_phrase <> ''";
                        case "like_dot_google" -> "SELECT count() FROM hits WHERE url LIKE '%.google.%'";
                        case "like_google" -> "SELECT count() FROM hits WHERE url LIKE '%google%'";
                        case "like_1b" -> "SELECT count() FROM hits WHERE url LIKE '%z%'";
                        default -> throw new IllegalStateException();
                    };
                    factory = compiler.compile(sql, context).getRecordCursorFactory();
                }
                case "like_short_str" -> {
                    engine.execute(
                            """
                                    CREATE TABLE short_s AS (
                                        SELECT
                                            CASE WHEN x % 20 = 0 THEN 'xxabc' ELSE 'xydefg' END::VARCHAR s
                                        FROM long_sequence(2_000_000)
                                    )
                                    """,
                            context
                    );
                    factory = compiler.compile("SELECT count() FROM short_s WHERE s LIKE '%abc%'", context).getRecordCursorFactory();
                }
                case "jit_short_avx2" -> {
                    engine.execute(
                            "CREATE TABLE short_t AS (SELECT (x % 1000)::SHORT s FROM long_sequence(10_000_000))",
                            context
                    );
                    factory = compiler.compile("SELECT count() FROM short_t WHERE s = 42", context).getRecordCursorFactory();
                }
                default -> throw new IllegalArgumentException("unknown workload: " + workload);
            }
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
        if (workerPool != null) {
            workerPool.halt();
            workerPool = null;
        }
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
        LogFactory.haltInstance();
    }

    private static void configureQuietLogging() {
        if (System.getProperty(LogFactory.CONFIG_SYSTEM_PROPERTY) != null) {
            return;
        }
        try {
            final Path conf = Files.createTempFile("filter-opt-bench-log-", ".conf");
            conf.toFile().deleteOnExit();
            Files.writeString(conf, """
                    writers=stdout
                    w.stdout.class=io.questdb.log.LogConsoleWriter
                    w.stdout.level=ERROR
                    """);
            System.setProperty(LogFactory.CONFIG_SYSTEM_PROPERTY, conf.toString());
        } catch (IOException e) {
            throw new RuntimeException(e);
        }
    }
}
