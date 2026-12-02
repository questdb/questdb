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
 * Measures what a posting index writer spends to index one batch of rows into a new index and flush it, the work WAL
 * apply does for each partition it writes. {@code commit()} flushes the batch as an in-order commit does, and
 * {@code commitDense()} as the index rebuild after an O3 merge does. {@code keyOrder} picks the key of each row from
 * {@code keyCount} symbol keys: {@code ASCENDING} cycles through them in order, {@code RANDOM} draws each row's key
 * from all of them, and {@code SPARSE} draws it from one key in sixteen, as a partition does that holds few of the
 * symbols of a large table. The score is the cost of one row.
 * <p>
 * Build and run (note {@code -am} so the benchmark links the in-tree core):
 * <pre>
 * mvn -pl benchmarks -am package -o -DskipTests
 * java --add-exports=java.base/jdk.internal.vm=ALL-UNNAMED --sun-misc-unsafe-memory-access=allow \
 *      --enable-native-access=ALL-UNNAMED -cp benchmarks/target/benchmarks.jar \
 *      org.questdb.PostingIndexWriterBatchBenchmark
 * </pre>
 */
@State(Scope.Thread)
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
    private static final int ROW_COUNT = 5_000_000;
    private static final int SPARSE_KEY_STEP = 16;
    @Param({"100000", "1000000"})
    public int keyCount;
    @Param({"ASCENDING", "RANDOM", "SPARSE"})
    public KeyOrder keyOrder;
    private int[] keys;
    private Path path;
    private String root;
    private PostingIndexWriter writer;

    public static void main(String[] args) throws RunnerException {
        Options opt = new OptionsBuilder()
                .include(PostingIndexWriterBatchBenchmark.class.getSimpleName())
                .build();
        new Runner(opt).run();
    }

    @Benchmark
    @OperationsPerInvocation(ROW_COUNT)
    public void commit() {
        addRows();
        writer.commit();
    }

    @Benchmark
    @OperationsPerInvocation(ROW_COUNT)
    public void commitDense() {
        addRows();
        writer.commitDense();
    }

    @TearDown(Level.Invocation)
    public void closeIndex() {
        writer.close();
    }

    @Setup(Level.Invocation)
    public void openIndex() {
        writer.of(path, NAME, COLUMN_NAME_TXN_NONE, true);
        writer.setNextTxnAtSeal(1);
    }

    @Setup(Level.Trial)
    public void setUp() throws IOException {
        keys = new int[ROW_COUNT];
        final Rnd rnd = new Rnd();
        for (int row = 0; row < ROW_COUNT; row++) {
            keys[row] = switch (keyOrder) {
                case ASCENDING -> row % keyCount;
                case RANDOM -> rnd.nextInt(keyCount);
                case SPARSE -> SPARSE_KEY_STEP * rnd.nextInt(keyCount / SPARSE_KEY_STEP);
            };
        }
        root = Files.createTempDirectory("posting-index-writer-bench").toString();
        final CairoConfiguration configuration = new DefaultCairoConfiguration(root);
        path = new Path().of(root);
        writer = new PostingIndexWriter(configuration);
    }

    @TearDown(Level.Trial)
    public void tearDown() throws IOException {
        writer = Misc.free(writer);
        path = Misc.free(path);
        try (Stream<java.nio.file.Path> files = Files.walk(new File(root).toPath())) {
            files.sorted(Comparator.reverseOrder()).forEach(p -> p.toFile().delete());
        }
    }

    private void addRows() {
        final int[] keys = this.keys;
        for (int row = 0; row < ROW_COUNT; row++) {
            writer.add(keys[row], row);
        }
        writer.setMaxValue(ROW_COUNT - 1);
    }

    public enum KeyOrder {
        ASCENDING, RANDOM, SPARSE
    }
}
