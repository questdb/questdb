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

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CommitMode;
import io.questdb.cairo.DefaultCairoConfiguration;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.mv.MatViewRefreshJob;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.wal.ApplyWal2TableJob;
import io.questdb.cairo.wal.CheckWalTransactionsJob;
import io.questdb.cairo.wal.WalUtils;
import io.questdb.cairo.wal.WalWriter;
import io.questdb.griffin.SqlCompiler;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.log.LogFactory;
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
 * Measures a year-long {@code REFRESH MATERIALIZED VIEW ... RANGE} of an hourly view over a base table with partition
 * gaps. A refresh that keeps view rows whose base partitions are gone recomputes only the buckets that overlap an
 * existing base partition, so it splits the range at every partition gap where the view holds rows and writes one
 * view WAL transaction per piece; a build without it writes the whole range in one transaction.
 * <ul>
 *     <li>{@code base}: {@code HOUR}, a {@code PARTITION BY HOUR} base with one hour in six populated over 2024,
 *     1,463 partition gaps; {@code DAY}, a {@code PARTITION BY DAY} base with no weekend partitions over 2024, 52
 *     gaps;</li>
 *     <li>{@code gaps}: {@code empty}, the base never held rows in its gaps, so the view holds none there either;
 *     {@code rows}, the base held rows in every hour, or every day, when the view's first build ran, and then dropped
 *     the partitions of its gaps, so the view keeps rows in every gap. A base DROP PARTITION invalidates the view on
 *     builds that do not keep view rows over removed base partitions, so {@code rows} measures only builds that do;</li>
 *     <li>{@code stage}: {@code refresh}, the refresh job's run for the RANGE, which writes the view's WAL;
 *     {@code apply}, the WAL apply of what that run wrote; {@code full}, a {@code REFRESH ... FULL}, which rebuilds the
 *     whole view in a single pass without the split, refresh and apply together, as the reference that the change must
 *     leave alone.</li>
 *     <li>{@code view}: the view's partitioning, {@code DAY}, or {@code default}, the one CREATE picks without
 *     {@code PARTITION BY}: {@code MONTH} for the view's {@code SAMPLE BY 1h}. Each piece's commit rewrites its view
 *     partition, so larger view partitions cost more per gap.</li>
 *     <li>{@code rows}: {@code same}, every RANGE recomputes the rows the view holds, which the WAL apply recognizes
 *     and skips; {@code changed}, a row added to every populated base hour before each RANGE, outside the measurement,
 *     so the RANGE replaces every bucket with new values, as after {@code ALTER MATERIALIZED VIEW ... AS} or a late
 *     backfill.</li>
 *     <li>{@code symbols}: the keys per hour bucket, 0 for none; with keys, each populated base hour holds one row per
 *     key, and the view one row per key and hour.</li>
 *     <li>{@code commitMode}: {@code nosync}, the default, or {@code adaptive}.</li>
 *     <li>{@code viewWal}: {@code applied}, the view's WAL applied everything when the RANGE starts; {@code lagging},
 *     it holds one transaction that the WAL apply has not reached, as after a refresh's commit on a busy view, here an
 *     empty replace range commit inside the first bucket, which writes no row and deletes none.</li>
 * </ul>
 * The view WAL transactions that one RANGE writes go to stdout once per trial. Run it with
 * {@code java -cp benchmarks/target/benchmarks.jar org.questdb.MatViewPartitionClipBenchmark}, narrowing the
 * parameters with {@code -p}, such as {@code -p view=default -p rows=changed}; it runs unchanged on builds without the
 * split.
 */
@State(Scope.Benchmark)
@BenchmarkMode(Mode.SingleShotTime)
@OutputTimeUnit(TimeUnit.MILLISECONDS)
@Warmup(iterations = 3)
@Measurement(iterations = 10)
@Fork(value = 1, jvmArgsAppend = {"--add-opens=java.base/java.lang=ALL-UNNAMED", "--add-exports=java.base/jdk.internal.vm=ALL-UNNAMED"})
public class MatViewPartitionClipBenchmark {
    private static final long DAY_MICROS = 86_400_000_000L;
    private static final int DAYS = 366;
    private static final int HOUR_BASE_POPULATED_HOUR_STEP = 6;
    private static final long HOUR_MICROS = 3_600_000_000L;
    private static final String RANGE_SQL = "REFRESH MATERIALIZED VIEW v RANGE FROM '2024-01-01' TO '2025-01-01'";
    private static final int ROWS_PER_POPULATED_HOUR = 60;
    // 2024-01-01T00:00:00Z, a Monday
    private static final long START_MICROS = 1_704_067_200_000_000L;
    @Param({"HOUR", "DAY"})
    public String base;
    @Param({"nosync", "adaptive"})
    public String commitMode;
    @Param({"empty", "rows"})
    public String gaps;
    @Param({"same", "changed"})
    public String rows;
    @Param({"refresh", "apply", "full"})
    public String stage;
    @Param({"0", "1000"})
    public int symbols;
    @Param({"DAY", "default"})
    public String view;
    @Param({"applied", "lagging"})
    public String viewWal;
    private String bumpSql;
    private SqlCompiler compiler;
    private SqlExecutionContext context;
    private Path dbRoot;
    private CairoEngine engine;
    private MatViewRefreshJob refreshJob;
    private boolean isViewWalLagging;
    private long viewTxnBefore;
    private TableToken viewToken;
    private ApplyWal2TableJob walApplyJob;

    public static void main(String[] args) throws RunnerException {
        final Options opt = new OptionsBuilder()
                .include(MatViewPartitionClipBenchmark.class.getSimpleName())
                .build();
        new Runner(opt).run();
    }

    @TearDown(Level.Invocation)
    public void afterInvocation() {
        if ("refresh".equals(stage)) {
            drainWal();
        }
    }

    @Setup(Level.Invocation)
    public void beforeInvocation() throws SqlException {
        if (bumpSql != null) {
            engine.execute(bumpSql, context);
            drainWal();
        }
        lagViewWal();
        viewTxnBefore = engine.getTableSequencerAPI().lastTxn(viewToken);
        switch (stage) {
            case "refresh" -> engine.execute(RANGE_SQL, context);
            case "apply" -> {
                engine.execute(RANGE_SQL, context);
                runRefreshJob();
            }
            case "full" -> {
            }
            default -> throw new IllegalArgumentException("unknown stage: " + stage);
        }
    }

    @Benchmark
    public long run() throws SqlException {
        switch (stage) {
            case "refresh" -> runRefreshJob();
            case "apply" -> drainWal();
            case "full" -> {
                engine.execute("REFRESH MATERIALIZED VIEW v FULL", context);
                runRefreshJob();
                drainWal();
            }
            default -> throw new IllegalArgumentException("unknown stage: " + stage);
        }
        return engine.getTableSequencerAPI().lastTxn(viewToken) - viewTxnBefore;
    }

    @Setup(Level.Trial)
    public void setUp() throws Exception {
        dbRoot = Files.createTempDirectory("mvClipBench-");
        final int commitModeValue = switch (commitMode) {
            case "nosync" -> CommitMode.NOSYNC;
            case "adaptive" -> CommitMode.ADAPTIVE;
            default -> throw new IllegalArgumentException("unknown commit mode: " + commitMode);
        };
        final CairoConfiguration configuration = new DefaultCairoConfiguration(dbRoot.toString()) {
            @Override
            public int getCommitMode() {
                return commitModeValue;
            }
        };
        engine = new CairoEngine(configuration);
        // swaps the no-op mat view state store for the real one
        engine.load();
        context = new SqlExecutionContextImpl(engine, 1).with(
                configuration.getFactoryProvider().getSecurityContextFactory().getRootContext(),
                null,
                null,
                -1,
                null
        );
        compiler = engine.getSqlCompiler();
        refreshJob = new MatViewRefreshJob(0, engine, 1);
        walApplyJob = new ApplyWal2TableJob(engine, 0);

        final boolean isGapWithRows = switch (gaps) {
            case "empty" -> false;
            case "rows" -> true;
            default -> throw new IllegalArgumentException("unknown gaps: " + gaps);
        };
        final boolean isChanged = switch (rows) {
            case "same" -> false;
            case "changed" -> true;
            default -> throw new IllegalArgumentException("unknown rows: " + rows);
        };
        final String viewPartitionBy = switch (view) {
            case "DAY" -> " PARTITION BY DAY";
            case "default" -> "";
            default -> throw new IllegalArgumentException("unknown view: " + view);
        };
        isViewWalLagging = switch (viewWal) {
            case "applied" -> false;
            case "lagging" -> true;
            default -> throw new IllegalArgumentException("unknown viewWal: " + viewWal);
        };
        final String keyColumn = symbols > 0 ? "sym, " : "";
        engine.execute("CREATE TABLE base (ts TIMESTAMP, " + (symbols > 0 ? "sym SYMBOL, " : "") + "v DOUBLE) TIMESTAMP(ts) PARTITION BY " + base + " WAL", context);
        // A MANUAL view refreshes only when the benchmark asks, so that the base inserts of the changed rows queue no
        // incremental refresh.
        final String viewSql = "SELECT ts, " + keyColumn + "count() AS c, sum(v) AS s FROM base SAMPLE BY 1h";
        engine.execute("CREATE MATERIALIZED VIEW v REFRESH MANUAL AS (" + viewSql + ")" + viewPartitionBy, context);
        viewToken = engine.verifyTableName("v");
        // the rows of a populated hour: one a minute, or one per key and at least one a minute without keys
        final long rowsPerHour = symbols > 0 ? symbols : ROWS_PER_POPULATED_HOUR;
        final long rowMicros = HOUR_MICROS / rowsPerHour;
        final String keyExpr = symbols > 0 ? "concat('s', (x - 1) % " + symbols + ") sym, " : "";
        // With gaps holding view rows, the base holds rows in its gaps too until the view's first build, which drops
        // them below.
        if ("HOUR".equals(base)) {
            final int hourStep = isGapWithRows ? 1 : HOUR_BASE_POPULATED_HOUR_STEP;
            final long baseRows = (long) DAYS * 24 / hourStep * rowsPerHour;
            // row x lands in populated hour (x - 1) / rowsPerHour, every hourStep hours
            engine.execute(
                    "INSERT INTO base SELECT (" + START_MICROS
                            + " + ((x - 1) / " + rowsPerHour + ") * " + hourStep * HOUR_MICROS
                            + " + ((x - 1) % " + rowsPerHour + ") * " + rowMicros + ")::TIMESTAMP, " + keyExpr + "x::DOUBLE "
                            + "FROM long_sequence(" + baseRows + ")",
                    context
            );
        } else {
            final long baseRows = (long) DAYS * 24 * rowsPerHour;
            // every hour of every day, without Saturdays and Sundays unless the gaps hold rows; 2024-01-01 is a Monday
            engine.execute(
                    "INSERT INTO base SELECT ts, " + keyColumn + "v FROM ("
                            + "SELECT (" + START_MICROS + " + (x - 1) * " + rowMicros + ")::TIMESTAMP ts, " + keyExpr + "x::DOUBLE v "
                            + "FROM long_sequence(" + baseRows + ")"
                            + ") WHERE ((ts::LONG - " + START_MICROS + ") / " + DAY_MICROS + ") % 7 < " + (isGapWithRows ? 7 : 5),
                    context
            );
        }
        drainWal();
        if (isChanged) {
            // one more row, 1 microsecond into every populated hour, which changes the hour's count and sum
            bumpSql = "INSERT INTO base SELECT ts + 1, " + (symbols > 0 ? "'s0', " : "") + "1.0 FROM (SELECT ts, count() FROM base SAMPLE BY 1h)";
        }
        // the view's first build
        engine.execute("REFRESH MATERIALIZED VIEW v INCREMENTAL", context);
        runRefreshJob();
        drainWal();
        final long expectedRows = countRows("(" + viewSql + ")");
        if (countRows("v") != expectedRows) {
            throw new IllegalStateException("the view did not build [rows=" + countRows("v") + ", expected=" + expectedRows + ']');
        }
        if (isGapWithRows) {
            // the base drops the partitions of its gaps, and the view keeps its rows there
            engine.execute(
                    "HOUR".equals(base)
                            ? "ALTER TABLE base DROP PARTITION WHERE ((ts::LONG - " + START_MICROS + ") / " + HOUR_MICROS + ") % " + HOUR_BASE_POPULATED_HOUR_STEP + " > 0"
                            : "ALTER TABLE base DROP PARTITION WHERE ((ts::LONG - " + START_MICROS + ") / " + DAY_MICROS + ") % 7 > 4",
                    context
            );
            drainWal();
            engine.execute("REFRESH MATERIALIZED VIEW v INCREMENTAL", context);
            runRefreshJob();
            drainWal();
            if (countRows("v") != expectedRows) {
                throw new IllegalStateException("the view did not keep its rows [rows=" + countRows("v") + ", expected=" + expectedRows + ']');
            }
        }
        // one RANGE outside the measurement, which compiles the SQL and reports the view WAL transactions it writes
        if (bumpSql != null) {
            engine.execute(bumpSql, context);
            drainWal();
        }
        lagViewWal();
        final long txnBefore = engine.getTableSequencerAPI().lastTxn(viewToken);
        engine.execute(RANGE_SQL, context);
        runRefreshJob();
        drainWal();
        System.out.println("[clip] base=" + base + ", partitions=" + countRows("table_partitions('base')")
                + ", view partitions=" + countRows("table_partitions('v')") + ", view rows=" + countRows("v")
                + ", view WAL txns per RANGE=" + (engine.getTableSequencerAPI().lastTxn(viewToken) - txnBefore));
        if (countRows("v") != expectedRows) {
            throw new IllegalStateException("the RANGE changed the view [rows=" + countRows("v") + ", expected=" + expectedRows + ']');
        }
    }

    @TearDown(Level.Trial)
    public void tearDown() throws IOException {
        refreshJob.close();
        walApplyJob.close();
        compiler.close();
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

    private long countRows(String tableName) throws SqlException {
        try (
                RecordCursorFactory factory = compiler.compile("SELECT count() FROM " + tableName, context).getRecordCursorFactory();
                RecordCursor cursor = factory.getCursor(context)
        ) {
            return cursor.hasNext() ? cursor.getRecord().getLong(0) : -1;
        }
    }

    private void drainWal() {
        //noinspection StatementWithEmptyBody
        while (walApplyJob.run()) ;
        if (new CheckWalTransactionsJob(engine).run()) {
            //noinspection StatementWithEmptyBody
            while (walApplyJob.run()) ;
        }
    }

    // With a lagging view WAL, commits a view transaction that the WAL apply has not reached when the RANGE starts.
    private void lagViewWal() {
        if (isViewWalLagging) {
            try (WalWriter walWriter = engine.getWalWriter(viewToken)) {
                // the first bucket's only row is at its start, so this replace range holds none
                walWriter.commitWithParams(START_MICROS + 1, START_MICROS + 2, WalUtils.WAL_DEDUP_MODE_REPLACE_RANGE);
            }
        }
    }

    private void runRefreshJob() {
        //noinspection StatementWithEmptyBody
        while (refreshJob.run()) ;
    }
}
