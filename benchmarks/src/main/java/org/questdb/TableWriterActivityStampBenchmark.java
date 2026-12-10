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
import io.questdb.cairo.CommitMode;
import io.questdb.cairo.DefaultCairoConfiguration;
import io.questdb.cairo.TableWriter;
import io.questdb.griffin.SqlException;
import io.questdb.std.datetime.MicrosecondClock;
import io.questdb.std.datetime.microtime.MicrosecondClockImpl;
import io.questdb.std.datetime.microtime.Micros;
import org.jetbrains.annotations.NotNull;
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

import java.io.Closeable;
import java.io.IOException;
import java.nio.file.FileVisitResult;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.SimpleFileVisitor;
import java.nio.file.attribute.BasicFileAttributes;
import java.util.concurrent.TimeUnit;

/**
 * Measures what a non-WAL table's writer pays for the activity stamp, which records in {@code _txn} when a commit last
 * touched the storage-policy live range:
 * <ul>
 *     <li>{@code append}: an in-order append without a commit, of the designated timestamp alone or of five columns.
 *     Each appended row's timestamp feeds the stamp;</li>
 *     <li>{@code commitPerRow}: an in-order append and a NOSYNC commit under the real wall clock. Nearly every commit
 *     falls in the second the stamp already holds, and skips the live range;</li>
 *     <li>{@code commitPerRowClockAhead}: the same with a wall clock that moves a second ahead at each commit, so that
 *     every commit is the first in its wall-clock second and works out the live range.</li>
 * </ul>
 * {@code shape} is the partitioning and the number of partitions of the table: one DAY or one MONTH partition, or 100
 * or 1,000 DAY partitions. The rows go to the newest partition. The benchmark builds on a revision without the stamp
 * too, which gives the baseline.
 * <p>
 * Build and run (note {@code -am} so the benchmark links the in-tree core):
 * <pre>
 * mvn -pl benchmarks -am package -DskipTests
 * java --add-exports=java.base/jdk.internal.vm=ALL-UNNAMED --sun-misc-unsafe-memory-access=allow \
 *      --enable-native-access=ALL-UNNAMED -cp benchmarks/target/benchmarks.jar \
 *      org.questdb.TableWriterActivityStampBenchmark
 * </pre>
 */
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.NANOSECONDS)
@Warmup(iterations = 3, time = 1)
@Measurement(iterations = 5, time = 1)
@Fork(value = 3, jvmArgsAppend = {
        "--add-exports=java.base/jdk.internal.vm=ALL-UNNAMED",
        "--sun-misc-unsafe-memory-access=allow",
        "--enable-native-access=ALL-UNNAMED"
})
public class TableWriterActivityStampBenchmark {
    // 2026-01-01T00:00:00.5Z, the start of the wall clock that moves ahead: later than every row the benchmark writes
    private static final long CLOCK_AHEAD_START_MICROS = 1_767_225_600_500_000L;
    private static final long ROW_STEP_MICROS = 256;

    public static void main(String[] args) throws RunnerException {
        Options opt = new OptionsBuilder()
                .include(TableWriterActivityStampBenchmark.class.getSimpleName())
                .build();
        new Runner(opt).run();
    }

    @Benchmark
    public void append(AppendState state) {
        state.table.append();
    }

    @Benchmark
    public void commitPerRow(CommitState state) {
        state.table.append();
        state.table.commit();
    }

    @Benchmark
    public void commitPerRowClockAhead(ClockAheadCommitState state) {
        state.clock.ticks += Micros.SECOND_MICROS;
        state.table.append();
        state.table.commit();
    }

    @State(Scope.Thread)
    public static class AppendState {
        @Param({"1", "5"})
        public int columnCount;
        private BenchmarkTable table;

        @Setup(Level.Trial)
        public void setUp() throws IOException, SqlException {
            table = new BenchmarkTable("DAY", columnCount, MicrosecondClockImpl.INSTANCE);
        }

        @TearDown(Level.Trial)
        public void tearDown() throws IOException {
            table.close();
        }

        // Keeps the rows an iteration leaves uncommitted from piling up for the next one.
        @TearDown(Level.Iteration)
        public void truncate() {
            table.truncate();
        }
    }

    @State(Scope.Thread)
    public static class ClockAheadCommitState {
        private final SettableClock clock = new SettableClock(CLOCK_AHEAD_START_MICROS);
        @Param({"DAY", "MONTH", "DAY_100", "DAY_1000"})
        public String shape;
        private BenchmarkTable table;

        @Setup(Level.Trial)
        public void setUp() throws IOException, SqlException {
            table = new BenchmarkTable(shape, 1, clock);
        }

        @TearDown(Level.Trial)
        public void tearDown() throws IOException {
            table.close();
        }
    }

    @State(Scope.Thread)
    public static class CommitState {
        @Param({"DAY", "MONTH", "DAY_100", "DAY_1000"})
        public String shape;
        private BenchmarkTable table;

        @Setup(Level.Trial)
        public void setUp() throws IOException, SqlException {
            table = new BenchmarkTable(shape, 1, MicrosecondClockImpl.INSTANCE);
        }

        @TearDown(Level.Trial)
        public void tearDown() throws IOException {
            table.close();
        }
    }

    // A non-WAL table in a temporary directory, with the writer the benchmark appends through: rows ROW_STEP_MICROS
    // apart, from the start of the newest partition.
    private static final class BenchmarkTable implements Closeable {
        private final int columnCount;
        private final CairoEngine engine;
        private final Path root;
        private final long startTimestamp;
        private final TableWriter writer;
        private long timestamp;
        private long value;

        BenchmarkTable(String shape, int columnCount, MicrosecondClock clock) throws IOException, SqlException {
            final String partitionBy = shape.startsWith("MONTH") ? "MONTH" : "DAY";
            final int partitionCount = switch (shape) {
                case "DAY_100" -> 100;
                case "DAY_1000" -> 1_000;
                default -> 1;
            };
            this.columnCount = columnCount;
            root = Files.createTempDirectory("activity-stamp-");
            engine = new CairoEngine(new DefaultCairoConfiguration(root.toString()) {
                @Override
                public int getCommitMode() {
                    return CommitMode.NOSYNC;
                }

                @Override
                public @NotNull MicrosecondClock getMicrosecondClock() {
                    return clock;
                }
            });
            engine.execute(columnCount == 1
                    ? "CREATE TABLE t (ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY " + partitionBy + " BYPASS WAL"
                    : "CREATE TABLE t (ts TIMESTAMP, a LONG, b DOUBLE, c INT, d LONG) TIMESTAMP(ts) PARTITION BY " + partitionBy + " BYPASS WAL"
            );
            if (partitionCount > 1) {
                // a row a day in the older partitions
                engine.execute("INSERT INTO t (ts) SELECT ((x - 1) * " + Micros.DAY_MICROS + ")::TIMESTAMP FROM long_sequence(" + (partitionCount - 1) + ")");
            }
            startTimestamp = (partitionCount - 1) * Micros.DAY_MICROS;
            timestamp = startTimestamp;
            writer = engine.getWriter(engine.verifyTableName("t"), "benchmark");
        }

        @Override
        public void close() throws IOException {
            writer.close();
            engine.close();
            deleteRecursively(root);
        }

        void append() {
            final TableWriter.Row row = writer.newRow(timestamp);
            if (columnCount > 1) {
                row.putLong(1, value++);
                row.putDouble(2, 1.5);
                row.putInt(3, 42);
                row.putLong(4, timestamp);
            }
            row.append();
            timestamp += ROW_STEP_MICROS;
        }

        void commit() {
            writer.commit();
        }

        void truncate() {
            writer.commit();
            writer.truncate();
            timestamp = startTimestamp;
        }

        private static void deleteRecursively(Path dir) throws IOException {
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
    }

    private static final class SettableClock implements MicrosecondClock {
        private long ticks;

        private SettableClock(long ticks) {
            this.ticks = ticks;
        }

        @Override
        public long getTicks() {
            return ticks;
        }
    }
}
