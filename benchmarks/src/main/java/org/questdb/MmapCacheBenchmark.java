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

import io.questdb.cairo.vm.MemoryCMRImpl;
import io.questdb.std.Files;
import io.questdb.std.FilesFacadeImpl;
import io.questdb.std.MemoryTag;
import io.questdb.std.Unsafe;
import io.questdb.std.str.Path;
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
import org.openjdk.jmh.annotations.Threads;
import org.openjdk.jmh.annotations.Warmup;

import java.io.IOException;
import java.io.RandomAccessFile;
import java.util.concurrent.TimeUnit;

/**
 * One operation covers the entire lifetime of a cached read-only view, including
 * draining the unmap queue on the benchmark thread. The two-reader case grows
 * both logical views by one page eight times, reading the same bytes regardless
 * of whether growth replaces a mapping. The underlying file is already warm.
 */
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.MICROSECONDS)
@State(Scope.Benchmark)
@Threads(1)
@Warmup(iterations = 3, time = 1)
@Measurement(iterations = 5, time = 1)
@Fork(value = 2, jvmArgsAppend = {
        "--sun-misc-unsafe-memory-access=allow",
        "--enable-native-access=ALL-UNNAMED"
})
public class MmapCacheBenchmark {
    private static final int STEPS = 8;
    private static final int TAG = MemoryTag.MMAP_TABLE_READER;
    @Param({"false", "true"})
    public boolean isAsync;
    @Param({"8", "8192"})
    public int pages;
    private long fd;
    private java.nio.file.Path file;
    private boolean isAsyncSaved;
    private boolean isCacheSaved;
    private long length;

    @Benchmark
    public long extendCached(LocalReader local) {
        try (MemoryCMRImpl view = local.open(length)) {
            long sum = view.getByte(0);
            for (int i = 0; i < STEPS; i++) {
                final long offset = length + i * Files.PAGE_SIZE;
                view.extend(offset + Files.PAGE_SIZE);
                sum += view.getByte(offset);
            }
            return sum;
        }
    }

    @Benchmark
    public long growTwoReaders() {
        long leftSize = length;
        long left = map();
        try {
            long rightSize = length;
            long right = map();
            try {
                long sum = read(left, length);
                for (int i = 0; i < STEPS; i++) {
                    final long next = leftSize + Files.PAGE_SIZE;
                    left = resize(left, leftSize, next);
                    leftSize = next;
                    right = resize(right, rightSize, next);
                    rightSize = next;
                    sum += read(right, next);
                    drain();
                }
                return sum;
            } finally {
                Files.munmap(right, rightSize, TAG);
            }
        } finally {
            Files.munmap(left, leftSize, TAG);
            drain();
        }
    }

    @Benchmark
    public long mapAndClose() {
        final long address = map();
        Files.munmap(address, length, TAG);
        drain();
        return address;
    }

    @Benchmark
    public long openCached(LocalReader local) {
        try (MemoryCMRImpl view = local.open(length)) {
            return view.getByte(0);
        }
    }

    @Benchmark
    public long readAndClose() {
        final long address = map();
        try {
            return read(address, length);
        } finally {
            Files.munmap(address, length, TAG);
            drain();
        }
    }

    @Setup
    public void setUp() throws IOException {
        isAsyncSaved = Files.ASYNC_MUNMAP_ENABLED;
        isCacheSaved = Files.FS_CACHE_ENABLED;
        Files.ASYNC_MUNMAP_ENABLED = isAsync;
        Files.FS_CACHE_ENABLED = true;
        length = pages * Files.PAGE_SIZE;
        file = java.nio.file.Files.createTempFile("mmap-cache", ".d");
        try (Path path = new Path().of(file.toString()); RandomAccessFile writer = new RandomAccessFile(file.toFile(), "rw")) {
            writer.setLength(length + STEPS * Files.PAGE_SIZE);
            for (int i = 0; i < pages + STEPS; i++) {
                writer.seek(i * Files.PAGE_SIZE);
                writer.write(1);
            }
            fd = Files.openRO(path.$());
            if (fd < 0) {
                throw new IOException("could not open " + file);
            }
        }
    }

    @TearDown
    public void tearDown() throws IOException {
        drain();
        Files.close(fd);
        Files.ASYNC_MUNMAP_ENABLED = isAsyncSaved;
        Files.FS_CACHE_ENABLED = isCacheSaved;
        java.nio.file.Files.delete(file);
    }

    private static long read(long address, long size) {
        long sum = 0;
        for (long offset = 0; offset < size; offset += Files.PAGE_SIZE) {
            sum += Unsafe.getByte(address + offset);
        }
        return sum;
    }

    private void drain() {
        if (isAsync) {
            Files.getMmapCache().asyncMunmap();
        }
    }

    private long map() {
        final long address = Files.mmap(fd, length, 0, Files.MAP_RO_GROW, TAG);
        if (address <= 0) {
            throw new IllegalStateException("mmap failed");
        }
        return address;
    }

    private long resize(long address, long previous, long next) {
        final long result = Files.mremap(fd, address, previous, next, 0, Files.MAP_RO_GROW, TAG);
        if (result <= 0) {
            throw new IllegalStateException("mremap failed");
        }
        return result;
    }

    // Keep a full-size view open throughout the trial. Each worker repeatedly
    // opens a private prefix, with or without growth inside the shared extent.
    @State(Scope.Thread)
    public static class LocalReader {
        private final Path path = new Path();
        private final MemoryCMRImpl pinned = new MemoryCMRImpl();
        private final MemoryCMRImpl reader = new MemoryCMRImpl();

        @Setup
        public void setUp(MmapCacheBenchmark benchmark) {
            path.of(benchmark.file.toString());
            pinned.ofColumn(FilesFacadeImpl.INSTANCE, path.$(), benchmark.length + STEPS * Files.PAGE_SIZE, TAG, -1, true);
        }

        @TearDown
        public void tearDown() {
            pinned.close();
            path.close();
        }

        private MemoryCMRImpl open(long size) {
            reader.ofColumn(FilesFacadeImpl.INSTANCE, path.$(), size, TAG, -1, true);
            return reader;
        }
    }
}
