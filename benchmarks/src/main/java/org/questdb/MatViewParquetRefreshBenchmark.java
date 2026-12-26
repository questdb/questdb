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

import io.questdb.BuildInformationHolder;
import io.questdb.PropServerConfiguration;
import io.questdb.PropertyKey;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.O3ParquetCounters;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.mv.MatViewRefreshJob;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.wal.ApplyWal2TableJob;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.log.LogFactory;
import io.questdb.std.Misc;
import io.questdb.std.Rnd;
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
import org.openjdk.jmh.runner.options.OptionsBuilder;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Comparator;
import java.util.Properties;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;

/**
 * The refresh of an IMMEDIATE materialized view with {@code FORMAT PARQUET} partitions, against the same refresh of a
 * view with native ones. The timed part is the refresh job's run for one base commit, which computes one bucket and
 * commits it to the view's WAL, and the WAL apply of that view commit; one thread runs both. The view keeps the open,
 * high, low, close and volume of {@value #SYMBOLS} symbols.
 * <ul>
 *     <li>{@code commit}: ONE_ROW, a base row in a new bucket; ROW_PER_SYMBOL, a row of every symbol in a new bucket;
 *     LATE_ROW_PER_SYMBOL, a row of every symbol in a past bucket, one bucket after the other; LATE_AFTER_FULL_REFRESH,
 *     the same into a partition that a single refresh built, as the first one of a view over existing data does;</li>
 *     <li>{@code isIndexed}: whether the view's symbol column has an index, of the default type BITMAP;</li>
 *     <li>{@code partition}: the view's default partitions, DAY for {@code SAMPLE BY 1m}, MONTH for {@code SAMPLE BY 5m}.
 *     The timed commits start with 987,000 rows in the day, two thirds of a full one, and with 8,462,000 in the month,
 *     95% of a full one. ROW_PER_SYMBOL fills both up; the other commits add 450 rows or none.</li>
 * </ul>
 * A commit into a Parquet partition writes the metadata of every row group again, encodes the row group it lands in again
 * and rebuilds the partition's symbol indexes. This extra time depends on the row groups that earlier commits left, so the
 * view's own refreshes fill the partition, {@value #ROW_GROUP_BUCKETS} buckets each: smaller in-order commits leave the
 * same row groups. Only LATE_AFTER_FULL_REFRESH fills it at once, which leaves a quarter of them, four times larger.
 * <p>
 * The extra time hardly depends on the rows of a commit that stays in one row group, as all commits here do, so the ratio
 * between the formats falls as commits grow. Every refresh here covers one base commit and makes one view commit. A refresh
 * over late base commits into separate buckets makes a view commit for each stretch of buckets and takes the extra time as
 * many times. The rows of one base commit count as one stretch, from the first bucket to the last.
 * <p>
 * The averages include the commits that rewrite a Parquet file to drop its dead bytes. They leave out the native
 * compaction of late rows, which comes once these outnumber the partition's rows, after more commits than a trial has.
 * <p>
 * The C allocator matters to LATE_AFTER_FULL_REFRESH. In most trials, glibc returns the buffers of the large row groups to
 * the OS after each commit, and faulting them in again adds about 6 ms to a Parquet commit into the DAY partition.
 * jemalloc keeps them. {@code questdb.sh} preloads it on Linux x86-64 when the package bundles a JRE; run the benchmark
 * with {@code LD_PRELOAD=core/src/main/bin/linux-x86-64/libjemalloc.so} to measure that setup.
 * <p>
 * Each trial prints the state it measured and the settings that decide it, which are the server's defaults. The 96 trials
 * take about 35 minutes and up to 4 GB in the temp directory:
 * <pre>
 *   mvn -pl benchmarks -am package -DskipTests
 *   java -jar benchmarks/target/benchmarks.jar MatViewParquetRefreshBenchmark -foe true
 * </pre>
 * Logging goes to stdout at ERROR level unless {@code -Dout=<log.conf>} is set.
 */
@State(Scope.Benchmark)
@BenchmarkMode(Mode.SingleShotTime)
@OutputTimeUnit(TimeUnit.MILLISECONDS)
@Warmup(iterations = 0) // setUp() warms the JVM up
@Measurement(iterations = MatViewParquetRefreshBenchmark.COMMITS)
@Fork(value = 3, jvmArgsAppend = {
        // as the server's launchers have them; an index rebuild runs several assertions per row
        "-ea",
        "-XX:+UseParallelGC",
        "--add-exports=java.base/jdk.internal.vm=ALL-UNNAMED",
        "--enable-native-access=ALL-UNNAMED",
        "--sun-misc-unsafe-memory-access=allow"
})
public class MatViewParquetRefreshBenchmark {
    // 18 row groups of ROW_PER_SYMBOL commits
    static final int COMMITS = 450;
    // In-order commits open a new row group once the last one holds a quarter of
    // cairo.partition.encoder.parquet.row.group.size, 25,000 rows by default.
    static final int ROW_GROUP_BUCKETS = 25;
    static final int SYMBOLS = 1_000;
    private static final int LATE_BUCKET = 200;
    private static final long MINUTE_MICROS = 60_000_000L;
    private static final long START_MICROS = 1_704_067_200_000_000L; // 2024-01-01T00:00:00Z
    // The timed commits start with a half-full last row group. ONE_ROW commits hardly grow it, so they see its average size.
    private static final int TAIL_BUCKETS = 12;
    private static final int WARMUP_BUCKETS = LATE_BUCKET + COMMITS + TAIL_BUCKETS;
    private static final long WARMUP_NANOS = 10_000_000_000L;
    private static final long WARMUP_START_MICROS = 946_684_800_000_000L; // 2000-01-01T00:00:00Z
    // 31 days: every step enters another month
    private static final long WARMUP_STEP_MICROS = 31 * 1_440 * MINUTE_MICROS;
    private final Rnd rnd = new Rnd();
    @Param
    public Commit commit;
    @Param({"false", "true"})
    public boolean isIndexed;
    @Param
    public Partition partition;
    // the last parameter in alphabetical order, so that JMH runs the two formats of a case back to back
    @Param({"NATIVE", "PARQUET"})
    public String viewFormat;
    private ApplyWal2TableJob applyJob;
    private int bucket;
    private CairoConfiguration configuration;
    private SqlExecutionContext context;
    private CairoEngine engine;
    private long inPlaceCount;
    private long partitionMicros;
    private MatViewRefreshJob refreshJob;
    private long rewriteCount;
    private Path root;
    private String startState;
    private long viewSeqTxn;
    private String viewSql;
    private TableToken viewToken;

    public static void main(String[] args) throws RunnerException {
        new Runner(new OptionsBuilder().include(MatViewParquetRefreshBenchmark.class.getSimpleName()).build()).run();
    }

    @Setup(Level.Invocation)
    public void commitBaseRows() throws SqlException {
        insertBuckets(bucket++, 1, commit == Commit.ONE_ROW ? 1 : SYMBOLS);
        drainWal();
        viewSeqTxn = engine.getTableSequencerAPI().lastTxn(viewToken);
    }

    @Benchmark
    public void refresh() {
        //noinspection StatementWithEmptyBody
        while (refreshJob.run()) ;
        drainWal();
    }

    @Setup(Level.Trial)
    public void setUp() throws Exception {
        try {
            createView();
            warmUp();
            // the warm-up drew as many values as it had time for, the measured rows are the same in every trial
            rnd.reset();
            final int buckets = (partition.buckets - COMMITS - TAIL_BUCKETS) / ROW_GROUP_BUCKETS * ROW_GROUP_BUCKETS + TAIL_BUCKETS;
            fillPartition(START_MICROS, buckets);
            check(
                    queryLong("SELECT count() FROM table_partitions('mv') WHERE " + (isParquet() ? "NOT " : "") + "isParquet") == 0,
                    "the view has partitions of the other format"
            );
            // INDEX (sym) takes its type from cairo.default.symbol.index.type
            check(
                    queryLong("SELECT count() FROM table_columns('mv') WHERE \"column\" = 'sym' AND indexed = " + isIndexed
                            + " AND indexType = '" + (isIndexed ? "BITMAP" : "") + '\'') == 1,
                    "the view's symbol column should have " + (isIndexed ? "a BITMAP index" : "no index")
            );
            startState = partitionState();
            final long rows = (long) buckets * SYMBOLS;
            final int rowGroupRows = commit == Commit.LATE_AFTER_FULL_REFRESH ? configuration.getPartitionEncoderParquetRowGroupSize() : ROW_GROUP_BUCKETS * SYMBOLS;
            check(partitionLong("numRows") == rows, "unexpected partition: " + startState);
            check(!isParquet() || rowGroupCount() == (rows + rowGroupRows - 1) / rowGroupRows, "not the row groups of a live view: " + startState);
            inPlaceCount = O3ParquetCounters.getInPlaceCount();
            rewriteCount = O3ParquetCounters.getRewriteCount();
        } catch (Throwable th) {
            // JMH skips the trial's @TearDown when its @Setup throws
            close();
            throw th;
        }
    }

    @TearDown(Level.Trial)
    public void tearDown() throws Exception {
        try {
            System.out.printf(
                    "%n[refresh] %s isIndexed=%b %s %s: %s -> %s, %d commits in place, %d rewrites [mergeAppend=%b, rowGroupSize=%,d, rewriteUnusedRatio=%s]%n",
                    commit, isIndexed, partition, viewFormat, startState, partitionState(),
                    O3ParquetCounters.getInPlaceCount() - inPlaceCount,
                    O3ParquetCounters.getRewriteCount() - rewriteCount,
                    configuration.isO3PartitionMergeAppendEnabled(),
                    configuration.getPartitionEncoderParquetRowGroupSize(),
                    configuration.getPartitionEncoderParquetO3RewriteUnusedRatio()
            );
            // every commit changes a volume, so a lost one shows up in the sum
            final String volumeSql = "SELECT sum((volume * 1_000)::LONG) FROM ";
            check(queryLong(volumeSql + "mv") == queryLong(volumeSql + '(' + viewSql + ')'), "the view differs from its SQL");
        } finally {
            close();
        }
    }

    @TearDown(Level.Invocation)
    public void verifyRefresh() {
        final long seqTxn = engine.getTableSequencerAPI().lastTxn(viewToken);
        check(seqTxn > viewSeqTxn, "the refresh wrote no transaction");
        check(engine.getTableSequencerAPI().getTxnTracker(viewToken).getWriterTxn() == seqTxn, "the view did not apply the refresh");
    }

    private static void check(boolean isMet, String message) {
        if (!isMet) {
            throw new IllegalStateException(message);
        }
    }

    // Keeps the per-commit INFO logs out of the results. A user-supplied -Dout log configuration wins.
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

    private void close() throws IOException {
        refreshJob = Misc.free(refreshJob);
        applyJob = Misc.free(applyJob);
        engine = Misc.free(engine);
        if (root != null) {
            try (Stream<Path> paths = Files.walk(root)) {
                paths.sorted(Comparator.reverseOrder()).forEach(path -> path.toFile().delete());
            }
            root = null;
        }
    }

    private void createView() throws Exception {
        configureQuietLogging();
        root = Files.createTempDirectory("mvParquetRefreshBench-");
        // The server's own defaults: DefaultCairoConfiguration has other ones for the Parquet encoder, the append pages
        // and GROUP BY, among others.
        final Properties properties = new Properties();
        // its MIME types come from a conf directory
        properties.setProperty(PropertyKey.HTTP_ENABLED.getPropertyPath(), "false");
        final PropServerConfiguration serverConfiguration = new PropServerConfiguration(
                root.toString(),
                properties,
                null,
                LogFactory.getLog(MatViewParquetRefreshBenchmark.class),
                new BuildInformationHolder()
        );
        configuration = serverConfiguration.getCairoConfiguration();
        engine = new CairoEngine(configuration);
        serverConfiguration.init(engine, null);
        // swaps the no-op mat view state store for the real one, so that the WAL apply queues refreshes
        engine.load();
        applyJob = new ApplyWal2TableJob(engine, 0);
        refreshJob = new MatViewRefreshJob(engine, 1);
        context = new SqlExecutionContextImpl(engine, 1).with(
                configuration.getFactoryProvider().getSecurityContextFactory().getRootContext(),
                null,
                rnd
        );
        viewSql = "SELECT ts, sym, first(price) AS open, max(price) AS high, min(price) AS low, last(price) AS close, "
                + "sum(amount) AS volume FROM trades SAMPLE BY " + partition.sampleBy;
        engine.execute(
                "CREATE TABLE trades (sym SYMBOL CAPACITY 4096, price DOUBLE, amount DOUBLE, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL",
                context
        );
        engine.execute(
                "CREATE MATERIALIZED VIEW mv AS (" + viewSql + ')' + (isIndexed ? ", INDEX (sym)" : "") + " FORMAT " + viewFormat,
                context
        );
        viewToken = engine.verifyTableName("mv");
    }

    private void drainWal() {
        //noinspection StatementWithEmptyBody
        while (applyJob.run()) ;
    }

    // Fills a partition from its start on, a row per symbol and bucket, and points commitBaseRows() at the case's first
    // bucket. Each refresh writes one row group, the last one a half-full one, unless the case wants a single refresh.
    private void fillPartition(long partitionMicros, int buckets) throws SqlException {
        this.partitionMicros = partitionMicros;
        final int step = commit == Commit.LATE_AFTER_FULL_REFRESH ? buckets : ROW_GROUP_BUCKETS;
        for (int i = 0; i < buckets; i += step) {
            insertBuckets(i, Math.min(step, buckets - i), SYMBOLS);
            drainWal();
            refresh();
        }
        bucket = commit.isLate ? LATE_BUCKET : buckets;
    }

    private void insertBuckets(int fromBucket, int buckets, int symbols) throws SqlException {
        engine.execute(
                "INSERT INTO trades SELECT 'S' || ((x - 1) % " + symbols + "), 100 + rnd_double(), rnd_double() * 10, "
                        + '(' + (partitionMicros + fromBucket * partition.bucketMicros) + " + ((x - 1) / " + symbols + ") * " + partition.bucketMicros + ")::TIMESTAMP "
                        + "FROM long_sequence(" + buckets * symbols + ')',
                context
        );
    }

    private boolean isParquet() {
        return "PARQUET".equals(viewFormat);
    }

    private long partitionLong(String column) throws SqlException {
        return queryLong("SELECT " + column + " FROM table_partitions('mv') WHERE minTimestamp = " + partitionMicros + "::TIMESTAMP");
    }

    private String partitionState() throws SqlException {
        return isParquet()
                ? String.format("%,d rows in %d row groups", partitionLong("numRows"), rowGroupCount())
                : String.format("%,d rows, %,d dead", partitionLong("numRows"), partitionLong("deadRows"));
    }

    private long queryLong(String sql) throws SqlException {
        try (
                RecordCursorFactory factory = engine.select(sql, context);
                RecordCursor cursor = factory.getCursor(context)
        ) {
            return cursor.hasNext() ? cursor.getRecord().getLong(0) : -1;
        }
    }

    private int rowGroupCount() {
        try (TableReader reader = engine.getReader(viewToken)) {
            final int partitionIndex = reader.getPartitionIndexByTimestamp(partitionMicros);
            reader.openPartition(partitionIndex);
            return reader.getAndInitParquetPartitionDecoder(partitionIndex).metadata().getRowGroupCount();
        }
    }

    // Runs the case's commits on smaller partitions until the JIT compiler has settled: in a fresh JVM, the first
    // refreshes of a native view take four times as long as later ones.
    private void warmUp() throws SqlException {
        final long start = System.nanoTime();
        for (long micros = WARMUP_START_MICROS; System.nanoTime() - start < WARMUP_NANOS; micros += WARMUP_STEP_MICROS) {
            fillPartition(micros, WARMUP_BUCKETS);
            for (int i = 0; i < COMMITS && System.nanoTime() - start < WARMUP_NANOS; i++) {
                commitBaseRows();
                refresh();
                verifyRefresh();
            }
        }
    }

    public enum Commit {
        ONE_ROW(false), ROW_PER_SYMBOL(false), LATE_ROW_PER_SYMBOL(true), LATE_AFTER_FULL_REFRESH(true);

        private final boolean isLate;

        Commit(boolean isLate) {
            this.isLate = isLate;
        }
    }

    public enum Partition {
        DAY("1m", MINUTE_MICROS, 1_440), MONTH("5m", 5 * MINUTE_MICROS, 31 * 288);

        private final long bucketMicros;
        private final int buckets;
        private final String sampleBy;

        Partition(String sampleBy, long bucketMicros, int buckets) {
            this.sampleBy = sampleBy;
            this.bucketMicros = bucketMicros;
            this.buckets = buckets;
        }
    }
}
