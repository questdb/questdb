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
import io.questdb.cairo.TableReader;
import io.questdb.cairo.sql.PartitionFormat;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.log.LogFactory;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Level;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OperationsPerInvocation;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.TearDown;
import org.openjdk.jmh.annotations.Threads;
import org.openjdk.jmh.annotations.Warmup;
import org.openjdk.jmh.runner.Runner;
import org.openjdk.jmh.runner.RunnerException;
import org.openjdk.jmh.runner.options.Options;
import org.openjdk.jmh.runner.options.OptionsBuilder;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Comparator;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;

/**
 * Measures how fast concurrent {@link TableReader}s map the same Parquet partitions. Every thread owns
 * a reader and opens and closes each partition in turn; the score is the time per partition.
 * <p>
 * {@code open} only maps the files. {@code openAndTouch} also reads a byte of every page of data.parquet,
 * which adds the page faults of a mapping that is not populated yet.
 * <p>
 * {@code reloadAndTouch} keeps the partitions open and reloads the reader after a commit to the native
 * partition, then reads a byte of every page of each data.parquet.
 * <p>
 * {@code isHeldOpen=true} keeps the partitions open in one more reader, as pooled readers do on a running
 * server. With {@code false} only the benchmark threads map the files.
 * <p>
 * Every open and unmap that reaches the kernel takes the process-wide mmap lock, so compare the results of
 * {@code open} and {@code openAndTouch} at several thread counts. {@code reloadAndTouch} commits before every
 * invocation and runs on one thread; {@code -t} would override that:
 * <pre>
 *   mvn -pl core install -DskipTests &amp;&amp; mvn -pl benchmarks package -DskipTests
 *   java -jar benchmarks/target/benchmarks.jar ParquetReaderMappingBenchmark -t 1
 *   java -jar benchmarks/target/benchmarks.jar ParquetReaderMappingBenchmark.open -t 4
 * </pre>
 */
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.MICROSECONDS)
@Warmup(iterations = 3, time = 1)
@Measurement(iterations = 5, time = 1)
@Fork(value = 2, jvmArgsAppend = {
        "--sun-misc-unsafe-memory-access=allow",
        "--enable-native-access=ALL-UNNAMED",
        "--add-exports=java.base/jdk.internal.vm=ALL-UNNAMED"
})
@Threads(4)
public class ParquetReaderMappingBenchmark {
    private static final int PARTITION_COUNT = 8;
    private static final int ROWS_PER_PARTITION = 250_000;

    public static void main(String[] args) throws RunnerException {
        Options opt = new OptionsBuilder()
                .include(ParquetReaderMappingBenchmark.class.getSimpleName())
                .build();
        new Runner(opt).run();
    }

    @Benchmark
    @OperationsPerInvocation(PARTITION_COUNT)
    public long open(ReaderState state) {
        final TableReader reader = state.reader;
        long sum = 0;
        for (int i = 0; i < PARTITION_COUNT; i++) {
            reader.openPartition(i);
            sum += reader.getParquetAddr(i);
            reader.closePartitionByIndex(i);
        }
        return sum;
    }

    @Benchmark
    @OperationsPerInvocation(PARTITION_COUNT)
    public long openAndTouch(ReaderState state) {
        final TableReader reader = state.reader;
        long sum = 0;
        for (int i = 0; i < PARTITION_COUNT; i++) {
            reader.openPartition(i);
            sum += io.questdb.std.Files.touchPages(reader.getParquetAddr(i), reader.getParquetFileSize(i));
            reader.closePartitionByIndex(i);
        }
        return sum;
    }

    @Benchmark
    @OperationsPerInvocation(PARTITION_COUNT)
    @Threads(1)
    public long reloadAndTouch(ReloadState state) {
        final TableReader reader = state.reader;
        reader.reload();
        long sum = 0;
        for (int i = 0; i < PARTITION_COUNT; i++) {
            reader.openPartition(i);
            sum += io.questdb.std.Files.touchPages(reader.getParquetAddr(i), reader.getParquetFileSize(i));
        }
        return sum;
    }

    @State(Scope.Benchmark)
    public static class EngineState {
        @Param({"true", "false"})
        public boolean isHeldOpen;
        // JMH may tear this state down before the thread states, so it owns their readers too.
        private final ObjList<TableReader> readers = new ObjList<>();
        private SqlExecutionContextImpl ctx;
        private CairoEngine engine;
        private Path root;

        @Setup(Level.Trial)
        public void setUp() throws Exception {
            configureQuietLogging();
            root = Files.createTempDirectory("parquet-reader-mapping-bench-");
            final CairoConfiguration configuration = new DefaultCairoConfiguration(root.toString());
            engine = new CairoEngine(configuration);
            ctx = new SqlExecutionContextImpl(engine, 1)
                    .with(configuration.getFactoryProvider().getSecurityContextFactory().getRootContext(), null);
            // The last partition stays native, the benchmark does not read it.
            engine.execute("CREATE TABLE x AS (SELECT rnd_double() a, rnd_double() b, rnd_double() c," +
                    " timestamp_sequence('2024-01-01', " + 86_400_000_000L / ROWS_PER_PARTITION + ") ts" +
                    " FROM long_sequence(" + (PARTITION_COUNT * ROWS_PER_PARTITION + 1) + "))" +
                    " TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL", ctx);
            engine.execute("ALTER TABLE x CONVERT PARTITION TO PARQUET WHERE ts >= 0", ctx);
            // commitOutOfOrder() inserts before this row
            engine.execute("INSERT INTO x VALUES (0, 0, 0, '2024-01-09T12')", ctx);
            engine.releaseInactive();

            final TableReader holder = newReader();
            for (int i = 0; i < PARTITION_COUNT; i++) {
                if (holder.getPartitionFormatFromMetadata(i) != PartitionFormat.PARQUET) {
                    throw new IllegalStateException("partition is not parquet [index=" + i + ']');
                }
                if (holder.openPartition(i) != ROWS_PER_PARTITION) {
                    throw new IllegalStateException("unexpected partition size [index=" + i + ']');
                }
                if (!isHeldOpen) {
                    holder.closePartitionByIndex(i);
                }
            }
        }

        @TearDown(Level.Trial)
        public void tearDown() throws IOException {
            Misc.freeObjListAndClear(readers);
            engine = Misc.free(engine);
            LogFactory.haltInstance();
            try (Stream<Path> files = Files.walk(root)) {
                files.sorted(Comparator.reverseOrder()).map(Path::toFile).forEach(File::delete);
            }
        }

        /**
         * Keeps the INFO logs of every partition open and close out of the results. A user-supplied
         * {@code -Dout} log configuration wins.
         */
        private static void configureQuietLogging() throws IOException {
            if (System.getProperty(LogFactory.CONFIG_SYSTEM_PROPERTY) != null) {
                return;
            }
            final Path conf = Files.createTempFile("parquetReaderMappingBenchLog-", ".conf");
            conf.toFile().deleteOnExit();
            Files.writeString(conf, """
                    writers=stdout
                    w.stdout.class=io.questdb.log.LogConsoleWriter
                    w.stdout.level=ERROR
                    """);
            System.setProperty(LogFactory.CONFIG_SYSTEM_PROPERTY, conf.toString());
        }

        private synchronized void commitOutOfOrder() throws SqlException {
            engine.execute("INSERT INTO x VALUES (0, 0, 0, '2024-01-09T06')", ctx);
        }

        private synchronized TableReader newReader() {
            final TableReader reader = engine.getReader("x");
            readers.add(reader);
            return reader;
        }
    }

    @State(Scope.Thread)
    public static class ReaderState {
        private TableReader reader;

        @Setup(Level.Trial)
        public void setUp(EngineState engineState) {
            reader = engineState.newReader();
        }
    }

    @State(Scope.Thread)
    public static class ReloadState {
        private TableReader reader;

        @Setup(Level.Invocation)
        public void commit(EngineState engineState) throws SqlException {
            engineState.commitOutOfOrder();
        }

        @Setup(Level.Trial)
        public void setUp(EngineState engineState) {
            reader = engineState.newReader();
            for (int i = 0; i < PARTITION_COUNT; i++) {
                reader.openPartition(i);
            }
        }
    }
}
