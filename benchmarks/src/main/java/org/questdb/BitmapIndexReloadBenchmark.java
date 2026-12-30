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
import io.questdb.cairo.TableWriter;
import io.questdb.cairo.idx.BitmapIndexFwdReader;
import io.questdb.cairo.idx.BitmapIndexWriter;
import io.questdb.cairo.idx.IndexReader;
import io.questdb.cairo.sql.RowCursor;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.std.FilesFacadeImpl;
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
import org.openjdk.jmh.annotations.Threads;
import org.openjdk.jmh.annotations.Warmup;

import java.io.IOException;
import java.nio.file.Files;
import java.util.concurrent.TimeUnit;

import static io.questdb.cairo.TableUtils.COLUMN_NAME_TXN_NONE;

/**
 * The first two keys have one row each. After each append, query either
 * the first two rows or the exact latest row of the selected key. Compare
 * a stable key with keys that just grew. The historical batch also probes
 * keys outside the range. Each invocation starts with the same file sizes
 * and key counts.
 */
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.NANOSECONDS)
@Threads(1)
@Warmup(iterations = 3, time = 1)
@Measurement(iterations = 5, time = 1)
@Fork(value = 2, jvmArgsAppend = {
        "--add-exports=java.base/jdk.internal.vm=ALL-UNNAMED",
        "--sun-misc-unsafe-memory-access=allow",
        "--enable-native-access=ALL-UNNAMED"
})
public class BitmapIndexReloadBenchmark {
    private static final int BATCH_KEYS = 16;
    private static final int BLOCKS = 1024;
    private static final int COMMITS = 256;

    @Benchmark
    @OperationsPerInvocation(BLOCKS)
    public long appendAndFind(IndexState state) {
        long sum = 0;
        for (int i = 0; i < BLOCKS; i++) {
            for (int k = 0; k < 4; k++) {
                state.writer.add(1, 2 + i * 4 + k);
            }
            state.reader.reloadConditionally();
            sum += find(state.reader, state.isAppendedKey ? 1 : 0, state.isLatest, state.isAppendedKey ? 5 + i * 4 : 0);
        }
        return sum;
    }

    @Benchmark
    @OperationsPerInvocation(BLOCKS)
    public long appendBatchAndFind(IndexState state) {
        long sum = 0;
        long row = 2;
        for (int i = 0; i < BLOCKS; i += BATCH_KEYS) {
            for (int key = 1; key <= BATCH_KEYS; key++) {
                for (int k = 0; k < 4; k++) {
                    state.writer.add(key, row++);
                }
            }
            state.reader.reloadConditionally();
            for (int key = 1; key <= BATCH_KEYS; key++) {
                final long latest = state.isAppendedKey ? row - 1 - (BATCH_KEYS - key) * 4L : 0;
                sum += find(state.reader, state.isAppendedKey ? key : 0, state.isLatest, latest);
            }
        }
        return sum;
    }

    @Benchmark
    @OperationsPerInvocation(COMMITS)
    public long commitAndFind(TableState state) {
        long sum = 0;
        for (int i = 0; i < COMMITS; i++) {
            state.append(3 + i, "b");
            state.writer.commit();
            state.reader.goActive();
            try {
                state.reader.openPartition(0);
                final IndexReader index = state.reader.getIndexReader(0, 0, IndexReader.DIR_FORWARD);
                sum += find(index, state.isAppendedKey ? 2 : 1, state.isLatest, state.isAppendedKey ? 2 + i : 0);
            } finally {
                state.reader.goPassive();
            }
        }
        return sum;
    }

    private static void delete(Path root) throws IOException {
        if (!FilesFacadeImpl.INSTANCE.rmdir(root)) {
            throw new IOException("could not delete " + root);
        }
    }

    private static long find(IndexReader index, int key, boolean isLatest, long latest) {
        final long lo = isLatest ? latest : 0;
        try (RowCursor cursor = index.getCursor(key, lo, isLatest ? latest : 1)) {
            // The cursor returns positions relative to lo. Reserve zero for no match.
            return cursor.hasNext() ? lo + cursor.next() + 1 : 0;
        }
    }

    @State(Scope.Thread)
    public static class IndexState {
        @Param({"false", "true"})
        public boolean isAppendedKey;
        @Param({"false", "true"})
        public boolean isLatest;
        private CairoConfiguration configuration;
        private Path path;
        private BitmapIndexFwdReader reader;
        private BitmapIndexWriter writer;

        @TearDown(Level.Invocation)
        public void endBatch() {
            reader.close();
            writer.close();
        }

        @Setup
        public void setUp() throws IOException {
            final String root = Files.createTempDirectory("bitmap-reload").toString();
            path = new Path().of(root);
            configuration = new DefaultCairoConfiguration(root);
            writer = new BitmapIndexWriter(configuration);
        }

        @Setup(Level.Invocation)
        public void startBatch() {
            writer.of(path, "s", COLUMN_NAME_TXN_NONE, 4);
            writer.add(0, 0);
            writer.add(1, 1);
            reader = new BitmapIndexFwdReader(configuration, path, "s", COLUMN_NAME_TXN_NONE, -1, 0);
        }

        @TearDown
        public void tearDown() throws IOException {
            try (Path root = path) {
                delete(root);
            }
        }
    }

    @State(Scope.Thread)
    public static class TableState {
        @Param({"false", "true"})
        public boolean isAppendedKey;
        @Param({"false", "true"})
        public boolean isLatest;
        private CairoEngine engine;
        private TableReader reader;
        private String root;
        private TableWriter writer;

        @TearDown(Level.Invocation)
        public void endBatch() {
            reader.close();
            engine.releaseAllReaders();
        }

        @Setup
        public void setUp() throws Exception {
            root = Files.createTempDirectory("table-reload").toString();
            final CairoConfiguration configuration = new DefaultCairoConfiguration(root);
            engine = new CairoEngine(configuration);
            try (SqlExecutionContextImpl context = new SqlExecutionContextImpl(engine, 1).with(
                    configuration.getFactoryProvider().getSecurityContextFactory().getRootContext()
            )) {
                engine.execute("CREATE TABLE x (s SYMBOL INDEX TYPE BITMAP CAPACITY 32, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL", context);
            }
            writer = engine.getWriter(engine.verifyTableName("x"), "benchmark");
        }

        @Setup(Level.Invocation)
        public void startBatch() {
            writer.truncate();
            append(1, "a");
            append(2, "b");
            writer.commit();
            reader = engine.getReader("x");
            reader.openPartition(0);
            reader.getIndexReader(0, 0, IndexReader.DIR_FORWARD);
            reader.goPassive();
        }

        @TearDown
        public void tearDown() throws IOException {
            writer.close();
            engine.close();
            try (Path path = new Path().of(root)) {
                delete(path);
            }
        }

        private void append(long ts, String symbol) {
            final TableWriter.Row row = writer.newRow(ts);
            row.putSym(0, symbol);
            row.append();
        }
    }
}
