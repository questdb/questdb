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
import io.questdb.cairo.O3ParquetCounters;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.mv.MatViewRefreshJob;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.wal.ApplyWal2TableJob;
import io.questdb.cairo.wal.CheckWalTransactionsJob;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.log.LogFactory;
import io.questdb.mp.WorkerPool;
import io.questdb.mp.WorkerPoolConfiguration;
import io.questdb.mp.WorkerPoolUtils;
import io.questdb.std.Misc;
import io.questdb.std.Rnd;

import java.io.IOException;
import java.nio.file.FileVisitResult;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.SimpleFileVisitor;
import java.nio.file.attribute.BasicFileAttributes;
import java.util.Arrays;

/**
 * Times the refresh of a materialized view whose partitions are Parquet, as {@code FORMAT PARQUET} makes them,
 * against the same refresh of a view with native partitions.
 * <p>
 * Each run creates a WAL base table with a row per symbol per minute over {@link #SEED_DAYS} daily partitions,
 * the last one up to noon, and an IMMEDIATE view over it that keeps the open, high, low, close and volume of each
 * symbol per minute ({@code SAMPLE BY 1m}), partitioned by day. A view day of {@code symbols} symbols, from
 * {@link #SYMBOL_COUNT_SWEEP}, holds {@code symbols * 1,440} rows. The Parquet view is created with {@code FORMAT PARQUET}, so every partition of it,
 * the last one included, is Parquet. Each iteration commits rows to the base and applies them, untimed, then times
 * the refresh job's run, which computes the buckets of the new rows and writes them to the view's WAL as a replace
 * commit, and the WAL apply of that commit to the view's partitions.
 * <p>
 * {@code refresh} and {@code apply} are the two timed parts, and {@code total} their sum. {@code total_x} and
 * {@code apply_x} give the Parquet time as a multiple of the native one. {@code in_place} and {@code rewrite} count
 * the Parquet O3 paths the applies took, from {@link O3ParquetCounters}: the Parquet path updates a partition in
 * place until its dead bytes cross the rewrite thresholds, so averages include amortized rewrites.
 * {@code workers > 0} adds a shared write pool, in which native O3 copies columns in parallel while Parquet O3 runs
 * a partition in one task.
 * <p>
 * Manual timing (not JMH), as the refresh job and the WAL apply are jobs that run until they find no work. Run with:
 * <pre>
 * java --add-exports=java.base/jdk.internal.vm=ALL-UNNAMED \
 *      -cp benchmarks/target/benchmarks.jar org.questdb.MatViewParquetRefreshBenchmark [scenario,...]
 * </pre>
 * The optional argument is a comma-separated list of scenario names to run. Logging goes to stdout at ERROR level
 * unless {@code -Dout=<log.conf>} is set.
 */
public class MatViewParquetRefreshBenchmark {
    private static final long DAY_MICROS = 86_400_000_000L;
    private static final int ITERATIONS = 20;
    private static final long MINUTE_MICROS = 60_000_000L;
    private static final int ROW_GROUP_SIZE = 100_000;
    // whole days before the last one, which the seed fills up to noon
    private static final int SEED_DAYS = 3;
    private static final long START_MICROS = 1_704_067_200_000_000L; // 2024-01-01T00:00:00Z
    // the minute after the seed's last one, where the tail scenarios write
    private static final long TAIL_MICROS = START_MICROS + (SEED_DAYS - 1) * DAY_MICROS + DAY_MICROS / 2;
    private static final int[] SYMBOL_COUNT_SWEEP = {256, 2_048};
    private static final String VIEW_SQL = "SELECT ts, sym, first(price) AS open, max(price) AS high, min(price) AS low, "
            + "last(price) AS close, sum(amount) AS volume FROM trades SAMPLE BY 1m";
    private static final int WARMUP_ITERATIONS = 3;
    private static final int[] WORKER_COUNT_SWEEP = {0, 4};
    private static boolean isHeaderPrinted;

    public static void main(String[] args) throws Exception {
        configureQuietLogging();
        final String filter = args.length > 0 ? "," + args[0] + "," : null;
        for (int symbols : SYMBOL_COUNT_SWEEP) {
            for (Scenario scenario : Scenario.values()) {
                if (filter != null && !filter.contains("," + scenario.label + ",")) {
                    continue;
                }
                for (int workers : WORKER_COUNT_SWEEP) {
                    final Result nat = runScenario(scenario, symbols, workers, false);
                    print(nat, null);
                    final Result pq = runScenario(scenario, symbols, workers, true);
                    print(pq, nat);
                }
            }
        }
        LogFactory.haltInstance();
    }

    private static double average(long[] timings) {
        double sum = 0;
        for (long t : timings) {
            sum += t;
        }
        return sum / timings.length;
    }

    /**
     * Keeps the per-commit INFO logs of the refresh job and the O3 path out of the result table. A user-supplied
     * {@code -Dout} log configuration wins.
     */
    private static void configureQuietLogging() throws IOException {
        if (System.getProperty(LogFactory.CONFIG_SYSTEM_PROPERTY) != null) {
            return;
        }
        final Path conf = Files.createTempFile("mvParquetRefreshBenchLog-", ".conf");
        conf.toFile().deleteOnExit();
        Files.writeString(conf, """
                writers=stdout
                w.stdout.class=io.questdb.log.LogConsoleWriter
                w.stdout.level=ERROR
                """);
        System.setProperty(LogFactory.CONFIG_SYSTEM_PROPERTY, conf.toString());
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

    private static void drainRefresh(MatViewRefreshJob refreshJob) {
        //noinspection StatementWithEmptyBody
        while (refreshJob.run()) ;
    }

    private static void drainWal(ApplyWal2TableJob applyJob, CheckWalTransactionsJob checkJob) {
        //noinspection StatementWithEmptyBody
        while (applyJob.run()) ;
        if (checkJob.run()) {
            //noinspection StatementWithEmptyBody
            while (applyJob.run()) ;
        }
    }

    private static String formatRatio(double value, double base) {
        return base > 0 ? String.format("%.2fx", value / base) : "-";
    }

    // Inserts the scenario's base rows of the iteration: a row per symbol, or a row of one symbol, at the minute.
    private static void insertBaseRows(CairoEngine engine, SqlExecutionContext ctx, Scenario scenario, int symbols, long minuteMicros) throws SqlException {
        final int rowCount = scenario.isAllSymbols ? symbols : 1;
        engine.execute(
                "INSERT INTO trades SELECT 'S' || (x - 1), 100 + rnd_double(), rnd_double() * 10, "
                        + minuteMicros + "::timestamp FROM long_sequence(" + rowCount + ")",
                ctx
        );
    }

    private static double percentile(long[] sorted, double pct) {
        int idx = (int) Math.ceil(pct * sorted.length / 100.0) - 1;
        idx = Math.max(0, Math.min(idx, sorted.length - 1));
        return sorted[idx];
    }

    private static void print(Result r, Result nat) {
        // printed late, so that the engine's startup log lines come before the table
        if (!isHeaderPrinted) {
            isHeaderPrinted = true;
            System.out.printf(
                    "%nMatViewParquetRefreshBenchmark: 1,440 view rows per symbol per day, %d iterations (+%d warmup)%n%n",
                    ITERATIONS, WARMUP_ITERATIONS
            );
            System.out.printf(
                    "%-14s %-8s %-8s %-8s %12s %10s %10s %10s %10s %10s %9s %9s %9s %8s%n",
                    "scenario", "symbols", "workers", "format", "refresh_ms", "apply_ms", "apply_p50", "total_ms", "total_p50",
                    "total_p90", "total_x", "apply_x", "in_place", "rewrite"
            );
        }
        System.out.printf(
                "%-14s %-8d %-8d %-8s %12.3f %10.3f %10.3f %10.3f %10.3f %10.3f %9s %9s %9s %8s%n",
                r.scenario.label,
                r.symbols,
                r.workers,
                r.isParquet ? "parquet" : "native",
                r.refreshAvgNs / 1_000_000.0,
                r.applyAvgNs / 1_000_000.0,
                r.applyP50Ns / 1_000_000.0,
                r.totalAvgNs / 1_000_000.0,
                r.totalP50Ns / 1_000_000.0,
                r.totalP90Ns / 1_000_000.0,
                nat != null ? formatRatio(r.totalAvgNs, nat.totalAvgNs) : "-",
                nat != null ? formatRatio(r.applyAvgNs, nat.applyAvgNs) : "-",
                r.isParquet ? Long.toString(r.inPlace) : "-",
                r.isParquet ? Long.toString(r.rewrite) : "-"
        );
    }

    private static long queryLong(CairoEngine engine, SqlExecutionContext ctx, String sql) throws SqlException {
        try (
                RecordCursorFactory factory = engine.select(sql, ctx);
                RecordCursor cursor = factory.getCursor(ctx)
        ) {
            return cursor.hasNext() ? cursor.getRecord().getLong(0) : -1;
        }
    }

    private static Result runIterations(
            CairoEngine engine,
            SqlExecutionContext ctx,
            ApplyWal2TableJob applyJob,
            CheckWalTransactionsJob checkJob,
            MatViewRefreshJob refreshJob,
            Scenario scenario,
            int symbols,
            int workers,
            boolean isParquet
    ) throws Exception {
        final TableToken viewToken = engine.verifyTableName("mv");
        final long[] refreshTimings = new long[ITERATIONS];
        final long[] applyTimings = new long[ITERATIONS];
        final long[] totalTimings = new long[ITERATIONS];
        long inPlace = 0;
        long rewrite = 0;
        for (int i = 0; i < WARMUP_ITERATIONS + ITERATIONS; i++) {
            final long minuteMicros = scenario.isTail
                    // a new minute after the newest base row, which the view's last partition takes
                    ? TAIL_MICROS + i * MINUTE_MICROS
                    // a minute of the middle day, from 10:00 on, whose bucket the view holds
                    : START_MICROS + DAY_MICROS + (600 + i) * MINUTE_MICROS;
            insertBaseRows(engine, ctx, scenario, symbols, minuteMicros);
            drainWal(applyJob, checkJob);
            final long viewSeqTxn = engine.getTableSequencerAPI().lastTxn(viewToken);

            final long inPlaceBefore = O3ParquetCounters.getInPlaceCount();
            final long rewriteBefore = O3ParquetCounters.getRewriteCount();
            final long t0 = System.nanoTime();
            drainRefresh(refreshJob);
            final long t1 = System.nanoTime();
            drainWal(applyJob, checkJob);
            final long t2 = System.nanoTime();

            // a refresh that wrote nothing would report as fast
            if (engine.getTableSequencerAPI().lastTxn(viewToken) == viewSeqTxn) {
                throw new IllegalStateException("refresh wrote no transaction [scenario=" + scenario.label + ", iteration=" + i + ']');
            }
            if (i >= WARMUP_ITERATIONS) {
                final int idx = i - WARMUP_ITERATIONS;
                refreshTimings[idx] = t1 - t0;
                applyTimings[idx] = t2 - t1;
                totalTimings[idx] = t2 - t0;
                inPlace += O3ParquetCounters.getInPlaceCount() - inPlaceBefore;
                rewrite += O3ParquetCounters.getRewriteCount() - rewriteBefore;
            }
        }

        // a commit that suspends the view or loses rows would otherwise report as fast
        if (engine.getTableSequencerAPI().isSuspended(viewToken)) {
            throw new IllegalStateException("view suspended [scenario=" + scenario.label + ']');
        }
        final long viewRows = queryLong(engine, ctx, "SELECT count() FROM mv");
        final long sqlRows = queryLong(engine, ctx, "SELECT count() FROM (" + VIEW_SQL + ")");
        if (viewRows != sqlRows) {
            throw new IllegalStateException("view differs from its SQL [scenario=" + scenario.label
                    + ", viewRows=" + viewRows + ", sqlRows=" + sqlRows + ']');
        }
        final long nativeParts = queryLong(engine, ctx, "SELECT count() FROM table_partitions('mv') WHERE NOT isParquet");
        final long parquetParts = queryLong(engine, ctx, "SELECT count() FROM table_partitions('mv') WHERE isParquet");
        if (isParquet ? nativeParts != 0 : parquetParts != 0) {
            throw new IllegalStateException("unexpected view partition format [scenario=" + scenario.label
                    + ", nativeParts=" + nativeParts + ", parquetParts=" + parquetParts + ']');
        }

        return new Result(
                scenario,
                symbols,
                workers,
                isParquet,
                average(refreshTimings),
                average(applyTimings),
                percentile(sorted(applyTimings), 50),
                average(totalTimings),
                percentile(sorted(totalTimings), 50),
                percentile(sorted(totalTimings), 90),
                inPlace,
                rewrite
        );
    }

    private static Result runScenario(Scenario scenario, int symbols, int workers, boolean isParquet) throws Exception {
        final Path dbRoot = Files.createTempDirectory("mvParquetRefreshBench-");
        try {
            final CairoConfiguration configuration = new BenchConfig(dbRoot.toString());
            try (CairoEngine engine = new CairoEngine(configuration)) {
                // swaps the no-op mat view state store for the real one, so that the WAL apply queues refreshes
                engine.load();
                final WorkerPool pool = workers > 0 ? startWriterPool(engine, workers) : null;
                try (
                        ApplyWal2TableJob applyJob = new ApplyWal2TableJob(engine, 0);
                        CheckWalTransactionsJob checkJob = new CheckWalTransactionsJob(engine);
                        MatViewRefreshJob refreshJob = new MatViewRefreshJob(engine, 1)
                ) {
                    // the fixed seed of ctx's Rnd gives the native and Parquet runs the same rows
                    final SqlExecutionContext ctx = new SqlExecutionContextImpl(engine, 1).with(
                            configuration.getFactoryProvider().getSecurityContextFactory().getRootContext(),
                            null,
                            new Rnd(42, 4242)
                    );
                    seed(engine, ctx, applyJob, checkJob, refreshJob, scenario, symbols, isParquet);
                    return runIterations(engine, ctx, applyJob, checkJob, refreshJob, scenario, symbols, workers, isParquet);
                } finally {
                    Misc.free(pool);
                }
            }
        } finally {
            deleteRecursively(dbRoot);
        }
    }

    private static void seed(
            CairoEngine engine,
            SqlExecutionContext ctx,
            ApplyWal2TableJob applyJob,
            CheckWalTransactionsJob checkJob,
            MatViewRefreshJob refreshJob,
            Scenario scenario,
            int symbols,
            boolean isParquet
    ) throws SqlException {
        engine.execute(
                "CREATE TABLE trades (sym SYMBOL CAPACITY 4096, price DOUBLE, amount DOUBLE, ts TIMESTAMP) "
                        + "TIMESTAMP(ts) PARTITION BY DAY WAL",
                ctx
        );
        engine.execute(
                "CREATE MATERIALIZED VIEW mv AS (" + VIEW_SQL + ")" + (scenario.isIndexed ? ", INDEX (sym)" : "")
                        + " PARTITION BY DAY" + (isParquet ? " FORMAT PARQUET" : ""),
                ctx
        );
        final long seedMinutes = (TAIL_MICROS - START_MICROS) / MINUTE_MICROS;
        engine.execute(
                "INSERT INTO trades SELECT 'S' || ((x - 1) % " + symbols + "), 100 + rnd_double(), rnd_double() * 10, "
                        + "(" + START_MICROS + " + ((x - 1) / " + symbols + ") * " + MINUTE_MICROS + ")::timestamp "
                        + "FROM long_sequence(" + seedMinutes * symbols + ")",
                ctx
        );
        drainWal(applyJob, checkJob);
        drainRefresh(refreshJob);
        drainWal(applyJob, checkJob);
        final long viewRows = queryLong(engine, ctx, "SELECT count() FROM mv");
        if (viewRows != seedMinutes * symbols) {
            throw new IllegalStateException("unexpected view row count after seeding [rows=" + viewRows + ']');
        }
    }

    private static long[] sorted(long[] timings) {
        final long[] copy = timings.clone();
        Arrays.sort(copy);
        return copy;
    }

    private static WorkerPool startWriterPool(CairoEngine engine, int workers) throws SqlException {
        final WorkerPool pool = new WorkerPool(new WorkerPoolConfiguration() {
            @Override
            public String getPoolName() {
                return "mv-parquet-refresh-bench-write";
            }

            @Override
            public int getWorkerCount() {
                return workers;
            }
        });
        try {
            WorkerPoolUtils.setupWriterJobs(pool, engine);
            pool.start();
            return pool;
        } catch (Throwable th) {
            Misc.free(pool);
            throw th;
        }
    }

    private enum Scenario {
        // a row of one symbol at a new minute: the view's last partition takes one row
        TAIL_ONE("tail_one", true, false, false),
        // a row per symbol at a new minute: the view's last partition takes a row per symbol
        TAIL_ALL("tail_all", true, true, false),
        // as TAIL_ALL, with an index on the view's sym column
        TAIL_ALL_INDEXED("tail_all_idx", true, true, true),
        // a row per symbol at a minute of the middle day: the refresh replaces a row per symbol in a historical
        // partition, as late base rows make it
        LATE_ALL("late_all", false, true, false);

        final boolean isAllSymbols;
        final boolean isIndexed;
        final boolean isTail;
        final String label;

        Scenario(String label, boolean isTail, boolean isAllSymbols, boolean isIndexed) {
            this.label = label;
            this.isTail = isTail;
            this.isAllSymbols = isAllSymbols;
            this.isIndexed = isIndexed;
        }
    }

    private static final class BenchConfig extends DefaultCairoConfiguration {
        BenchConfig(CharSequence root) {
            super(root);
        }

        // the server defaults, which DefaultCairoConfiguration does not use

        @Override
        public double getPartitionEncoderParquetMinCompressionRatio() {
            return 1.2;
        }

        @Override
        public int getPartitionEncoderParquetRowGroupSize() {
            return ROW_GROUP_SIZE;
        }
    }

    private record Result(
            Scenario scenario,
            int symbols,
            int workers,
            boolean isParquet,
            double refreshAvgNs,
            double applyAvgNs,
            double applyP50Ns,
            double totalAvgNs,
            double totalP50Ns,
            double totalP90Ns,
            long inPlace,
            long rewrite
    ) {
    }
}
