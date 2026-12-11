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
import io.questdb.cairo.DefaultCairoConfiguration;
import io.questdb.cairo.idx.PostingIndexWriter;
import io.questdb.std.Misc;
import io.questdb.std.Rnd;
import io.questdb.std.str.Path;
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
import org.openjdk.jmh.annotations.Warmup;
import org.openjdk.jmh.runner.Runner;
import org.openjdk.jmh.runner.RunnerException;
import org.openjdk.jmh.runner.options.Options;
import org.openjdk.jmh.runner.options.OptionsBuilder;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.util.Comparator;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;

import static io.questdb.cairo.TableUtils.COLUMN_NAME_TXN_NONE;

/**
 * Measures what a posting index writer spends to index one batch of rows and flush it, the work WAL apply does for
 * each partition it writes. {@code commit()} and {@code commitDense()} index the batch into a new index and flush it
 * as an in-order commit and as the index rebuild after an O3 merge do. {@code commitToOpenIndex()} commits batch after
 * batch to a writer that stays open, as in-order commits to the last partition do.
 * <p>
 * {@code keyOrder} picks the key of each row from {@code keyCount} symbol keys: {@code ASCENDING} cycles through them
 * in order, {@code RANDOM} draws it from all of them, {@code EVERY_16TH} from every sixteenth key, as a partition does
 * that holds few of the symbols of a large table, {@code EVERY_5TH} from every fifth key, which leaves a batch just
 * too sparse to index by key, and {@code EVERY_3RD} from every third key, which turns the batch dense late.
 * {@code TOP_FIFTH_ASC} cycles in order through the newest fifth of the keys, as a symbol with growing IDs does. Below
 * {@code PostingIndexWriter.DIRECT_KEY_FLOOR} keys the writer indexes the sparse orders by key anyway. The score is
 * the cost of one row.
 * <p>
 * Build and run (note {@code -am} so the benchmark links the in-tree core):
 * <pre>
 * mvn -pl benchmarks -am package -o -DskipTests
 * java --add-exports=java.base/jdk.internal.vm=ALL-UNNAMED --sun-misc-unsafe-memory-access=allow \
 *      --enable-native-access=ALL-UNNAMED -cp benchmarks/target/benchmarks.jar \
 *      org.questdb.PostingIndexWriterBatchBenchmark
 * </pre>
 */
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.NANOSECONDS)
@Warmup(iterations = 3, time = 2)
@Measurement(iterations = 5, time = 2)
@Fork(value = 1, jvmArgsAppend = {
        "--add-exports=java.base/jdk.internal.vm=ALL-UNNAMED",
        "--sun-misc-unsafe-memory-access=allow",
        "--enable-native-access=ALL-UNNAMED"
})
public class PostingIndexWriterBatchBenchmark {
    private static final String NAME = "x";
    // The open index takes a new index after this many commits, before the 128th generation seals it.
    private static final int OPEN_INDEX_COMMIT_LIMIT = 20;
    private static final int ROW_COUNT = 5_000_000;

    public static void main(String[] args) throws RunnerException {
        Options opt = new OptionsBuilder()
                .include(PostingIndexWriterBatchBenchmark.class.getSimpleName())
                .build();
        new Runner(opt).run();
    }

    @Benchmark
    @OperationsPerInvocation(ROW_COUNT)
    public void commit(Batch batch, NewIndex index) {
        batch.addRows(index.writer, 0);
        index.writer.commit();
    }

    @Benchmark
    @OperationsPerInvocation(ROW_COUNT)
    public void commitDense(Batch batch, NewIndex index) {
        batch.addRows(index.writer, 0);
        index.writer.commitDense();
    }

    @Benchmark
    @OperationsPerInvocation(ROW_COUNT)
    public void commitToOpenIndex(Batch batch, OpenIndex index) {
        index.commitBatch(batch);
    }

    @State(Scope.Thread)
    public static class Batch {
        @Param({"100000", "1000000", "10000000"})
        public int keyCount;
        @Param({"ASCENDING", "RANDOM", "EVERY_16TH", "EVERY_5TH", "EVERY_3RD", "TOP_FIFTH_ASC"})
        public KeyOrder keyOrder;
        private CairoConfiguration configuration;
        private int[] keys;
        private Path path;
        private String root;

        @Setup(Level.Trial)
        public void setUp() throws IOException {
            keys = new int[ROW_COUNT];
            final Rnd rnd = new Rnd();
            for (int row = 0; row < ROW_COUNT; row++) {
                keys[row] = switch (keyOrder) {
                    case ASCENDING -> row % keyCount;
                    case RANDOM -> rnd.nextInt(keyCount);
                    case EVERY_16TH -> 16 * rnd.nextInt(keyCount / 16);
                    case EVERY_5TH -> 5 * rnd.nextInt(keyCount / 5);
                    case EVERY_3RD -> 3 * rnd.nextInt(keyCount / 3);
                    case TOP_FIFTH_ASC -> keyCount - keyCount / 5 + row % (keyCount / 5);
                };
            }
            root = Files.createTempDirectory("posting-index-writer-bench").toString();
            configuration = new DefaultCairoConfiguration(root);
            path = new Path().of(root);
        }

        @TearDown(Level.Trial)
        public void tearDown() throws IOException {
            path = Misc.free(path);
            try (Stream<java.nio.file.Path> files = Files.walk(new File(root).toPath())) {
                files.sorted(Comparator.reverseOrder()).forEach(p -> p.toFile().delete());
            }
        }

        private void addRows(PostingIndexWriter writer, long firstRow) {
            final int[] keys = this.keys;
            for (int row = 0; row < ROW_COUNT; row++) {
                writer.add(keys[row], firstRow + row);
            }
            writer.setMaxValue(firstRow + ROW_COUNT - 1);
        }

        private void openNewIndex(PostingIndexWriter writer) {
            writer.of(path, NAME, COLUMN_NAME_TXN_NONE, true);
            writer.setNextTxnAtSeal(1);
        }
    }

    public enum KeyOrder {
        ASCENDING, RANDOM, EVERY_16TH, EVERY_5TH, EVERY_3RD, TOP_FIFTH_ASC
    }

    @State(Scope.Thread)
    public static class NewIndex {
        private PostingIndexWriter writer;

        @TearDown(Level.Invocation)
        public void close() {
            writer.close();
        }

        @Setup(Level.Invocation)
        public void open(Batch batch) {
            batch.openNewIndex(writer);
        }

        @Setup(Level.Trial)
        public void setUp(Batch batch) {
            writer = new PostingIndexWriter(batch.configuration);
        }

        @TearDown(Level.Trial)
        public void tearDown() {
            writer = Misc.free(writer);
        }
    }

    @State(Scope.Thread)
    public static class OpenIndex {
        private int commitCount;
        private long nextRow;
        private PostingIndexWriter writer;

        @TearDown(Level.Iteration)
        public void close() {
            writer.close();
        }

        @Setup(Level.Iteration)
        public void open(Batch batch) {
            openWithBatch(batch);
        }

        @TearDown(Level.Invocation)
        public void reopenAtCommitLimit(Batch batch) {
            if (++commitCount == OPEN_INDEX_COMMIT_LIMIT) {
                writer.close();
                openWithBatch(batch);
            }
        }

        @Setup(Level.Trial)
        public void setUp(Batch batch) {
            writer = new PostingIndexWriter(batch.configuration);
        }

        @TearDown(Level.Trial)
        public void tearDown() {
            writer = Misc.free(writer);
        }

        private void commitBatch(Batch batch) {
            batch.addRows(writer, nextRow);
            nextRow += ROW_COUNT;
            writer.commit();
        }

        // The timed commits find the writer holding the buffers of an earlier batch, as a writer does that stays open.
        private void openWithBatch(Batch batch) {
            batch.openNewIndex(writer);
            nextRow = 0;
            commitBatch(batch);
            commitCount = 0;
        }
    }
}
