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
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.DefaultCairoConfiguration;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.VarcharTypeDriver;
import io.questdb.cairo.sql.PartitionFormat;
import io.questdb.griffin.SqlExecutionContextImpl;
import io.questdb.griffin.engine.table.parquet.ParquetCompression;
import io.questdb.griffin.engine.table.parquet.ParquetPartitionDecoder;
import io.questdb.griffin.engine.table.parquet.RowGroupBuffers;
import io.questdb.log.LogFactory;
import io.questdb.std.DirectIntList;
import io.questdb.std.MemoryTag;
import io.questdb.std.Misc;
import io.questdb.std.Rnd;
import io.questdb.std.str.Utf8Sequence;
import io.questdb.std.str.Utf8SplitString;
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
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Comparator;
import java.util.concurrent.TimeUnit;

/**
 * Measures Parquet partition decode paths:
 * <ul>
 *   <li>{@link FixedWidthDecompress}: LONG row-group decode for LZ4_RAW, ZSTD, and SNAPPY, with
 *       small and default data pages.</li>
 *   <li>{@link VarcharDecompress}: VARCHAR_SLICE row-group decode for LZ4_RAW, ZSTD, and SNAPPY
 *       (short 8-byte strings vs long 80-byte URL-like strings).</li>
 *   <li>{@link SubRangeDecode}: partial row-range decode over a multi-page INT64 column chunk.</li>
 *   <li>{@link VarcharScan}: LZ4_RAW VARCHAR_SLICE decode that also reads every string, as a filter does, with
 *       whole pages and with windows. Windows save memory bandwidth, so run it with one thread and with all
 *       threads: {@code -t 1} and {@code -t max}.</li>
 * </ul>
 * <p>
 * Run:
 * <pre>
 *   mvn -pl benchmarks -am package -DskipTests
 *   java -jar benchmarks/target/benchmarks.jar ParquetDecodeFixesBenchmark
 * </pre>
 */
public class ParquetDecodeFixesBenchmark {
    private static final int ROW_GROUP_ROWS = 100_000;
    private static final int SUB_RANGE_ROWS = 4_096;

    public static void main(String[] args) throws RunnerException {
        Options opt = new OptionsBuilder()
                .include(ParquetDecodeFixesBenchmark.class.getSimpleName())
                .build();
        new Runner(opt).run();
        LogFactory.haltInstance();
    }

    private static void deleteTree(Path root) throws IOException {
        if (root != null && Files.exists(root)) {
            try (java.util.stream.Stream<Path> stream = Files.walk(root)) {
                stream.sorted(Comparator.reverseOrder()).forEach(path -> {
                    try {
                        Files.deleteIfExists(path);
                    } catch (Exception ignore) {
                    }
                });
            }
        }
    }

    private static int parseCodec(String name) {
        return switch (name) {
            case "LZ4_RAW" -> ParquetCompression.COMPRESSION_LZ4_RAW;
            case "ZSTD" -> ParquetCompression.COMPRESSION_ZSTD;
            case "SNAPPY" -> ParquetCompression.COMPRESSION_SNAPPY;
            default -> throw new IllegalArgumentException("unknown codec: " + name);
        };
    }

    @State(Scope.Thread)
    @BenchmarkMode(Mode.AverageTime)
    @OutputTimeUnit(TimeUnit.MICROSECONDS)
    @Warmup(iterations = 3, time = 1)
    @Measurement(iterations = 5, time = 1)
    @Fork(1)
    public static class FixedWidthDecompress extends BaseDecodeState {
        @Param({"LZ4_RAW", "ZSTD", "SNAPPY"})
        public String codec;

        // 0 keeps the default data page size of 1 MiB, one page per row group here.
        @Param({"32768", "0"})
        public int dataPageSize;

        @Benchmark
        public long decodeLong() {
            decoder.decodeRowGroup(rowGroupBuffers, columns, 0, 0, rowGroupSize);
            return rowGroupBuffers.getChunkDataSize(0);
        }

        @Setup(Level.Trial)
        public void setUp() throws Exception {
            initPartition(
                    "parquet-fixed-bench-",
                    parseCodec(codec),
                    dataPageSize,
                    "CREATE TABLE t (v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL",
                    "INSERT INTO t SELECT rnd_long(0, 1_000_000, 0), timestamp_sequence('2024-01-01', 100_000L)"
                            + " FROM long_sequence(" + ROW_GROUP_ROWS + ")",
                    "INSERT INTO t VALUES (0, '2024-01-02T00:00:00.000000Z')",
                    ColumnType.LONG
            );
        }

        @TearDown(Level.Trial)
        public void tearDown() throws Exception {
            closePartition();
        }
    }

    @State(Scope.Thread)
    @BenchmarkMode(Mode.AverageTime)
    @OutputTimeUnit(TimeUnit.MICROSECONDS)
    @Warmup(iterations = 3, time = 1)
    @Measurement(iterations = 5, time = 1)
    @Fork(1)
    public static class SubRangeDecode extends BaseDecodeState {
        @Benchmark
        public long decodeAllSubRanges() {
            long acc = 0;
            for (int lo = 0; lo < rowGroupSize; lo += SUB_RANGE_ROWS) {
                int hi = Math.min(lo + SUB_RANGE_ROWS, rowGroupSize);
                decoder.decodeRowGroup(rowGroupBuffers, columns, 0, lo, hi);
                acc += rowGroupBuffers.getChunkDataSize(0);
            }
            return acc;
        }

        @Benchmark
        public long decodeLateSubRange() {
            decoder.decodeRowGroup(rowGroupBuffers, columns, 0, rowGroupSize - SUB_RANGE_ROWS, rowGroupSize);
            return rowGroupBuffers.getChunkDataSize(0);
        }

        @Setup(Level.Trial)
        public void setUp() throws Exception {
            initPartition(
                    "parquet-subrange-bench-",
                    ParquetCompression.COMPRESSION_LZ4_RAW,
                    32_768,
                    "CREATE TABLE t (v LONG, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL",
                    "INSERT INTO t SELECT rnd_long(), timestamp_sequence('2024-01-01', 100_000L)"
                            + " FROM long_sequence(" + ROW_GROUP_ROWS + ")",
                    "INSERT INTO t VALUES (0, '2024-01-02T00:00:00.000000Z')",
                    ColumnType.LONG
            );
        }

        @TearDown(Level.Trial)
        public void tearDown() throws Exception {
            closePartition();
        }
    }

    @State(Scope.Thread)
    @BenchmarkMode(Mode.AverageTime)
    @OutputTimeUnit(TimeUnit.MICROSECONDS)
    @Warmup(iterations = 3, time = 1)
    @Measurement(iterations = 5, time = 1)
    @Fork(1)
    public static class VarcharDecompress extends BaseDecodeState {
        @Param({"LZ4_RAW", "ZSTD", "SNAPPY"})
        public String codec;

        @Param({"8", "80"})
        public int stringLength;

        @Benchmark
        public long decodeVarcharSlice() {
            decoder.decodeRowGroup(rowGroupBuffers, columns, 0, 0, rowGroupSize);
            return rowGroupBuffers.getChunkAuxSize(0);
        }

        @Setup(Level.Trial)
        public void setUp() throws Exception {
            // Unique compressible strings force DELTA_LENGTH_BYTE_ARRAY with realistic compression ratios.
            final String strExpr = stringLength <= 16
                    ? "left('k_' || x || '_0123456789abcdef', " + stringLength + ")"
                    : "left('https://example.com/articles/parquet-decode/' || (x % 97) || '/item-' || x || '-0123456789abcdefghijklmnopqrstuvwxyz', " + stringLength + ")";
            initPartition(
                    "parquet-varchar-bench-",
                    parseCodec(codec),
                    0,
                    "CREATE TABLE t (s VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL",
                    "INSERT INTO t SELECT " + strExpr + ", timestamp_sequence('2024-01-01', 100_000L)"
                            + " FROM long_sequence(" + ROW_GROUP_ROWS + ")",
                    "INSERT INTO t VALUES ('x', '2024-01-02T00:00:00.000000Z')",
                    ColumnType.VARCHAR_SLICE
            );
        }

        @TearDown(Level.Trial)
        public void tearDown() throws Exception {
            closePartition();
        }
    }

    @State(Scope.Thread)
    @BenchmarkMode(Mode.AverageTime)
    @OutputTimeUnit(TimeUnit.MICROSECONDS)
    @Warmup(iterations = 3, time = 1)
    @Measurement(iterations = 5, time = 1)
    @Fork(1)
    public static class VarcharScan extends BaseDecodeState {
        @Param({"8", "80"})
        public int stringLength;
        // 0 decodes whole pages, 131072 is the server's default window.
        @Param({"0", "131072"})
        public int windowSize;
        private final Utf8SplitString view = new Utf8SplitString();

        @Benchmark
        public long decodeAndRead() {
            if (windowSize == 0) {
                decoder.decodeRowGroup(rowGroupBuffers, columns, 0, 0, rowGroupSize);
                return readStrings(0, rowGroupSize);
            }
            long acc = 0;
            for (int lo = 0; lo < rowGroupSize; ) {
                final int hi = decoder.decodeRowGroupWindow(rowGroupBuffers, columns, 0, 0, rowGroupSize, lo, windowSize);
                acc += readStrings(lo, hi);
                lo = hi;
            }
            return acc;
        }

        @Setup(Level.Trial)
        public void setUp() throws Exception {
            // Random numbers between constant parts, so that LZ4 finds short matches, as in real URLs.
            initPartition(
                    "parquet-varchar-scan-bench-",
                    ParquetCompression.COMPRESSION_LZ4_RAW,
                    0,
                    "CREATE TABLE t (s VARCHAR, ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY BYPASS WAL",
                    "INSERT INTO t SELECT left(rnd_int(1_000, 9_999, 0) || '.example.com/catalog/' || rnd_int(10_000, 99_999, 0)"
                            + " || '/item?id=' || rnd_long(1_000_000_000, 9_999_999_999, 0) || '&session='"
                            + " || rnd_long(1_000_000_000_000_000, 9_999_999_999_999_999, 0) || '&source=search', " + stringLength + ")"
                            + ", timestamp_sequence('2024-01-01', 100_000L) FROM long_sequence(" + ROW_GROUP_ROWS + ")",
                    "INSERT INTO t VALUES ('x', '2024-01-02T00:00:00.000000Z')",
                    ColumnType.VARCHAR_SLICE
            );
        }

        @TearDown(Level.Trial)
        public void tearDown() throws Exception {
            closePartition();
        }

        private long readStrings(int rowLo, int rowHi) {
            final long auxAddr = rowGroupBuffers.getChunkAuxPtr(0);
            long acc = 0;
            for (int row = rowLo; row < rowHi; row++) {
                final Utf8Sequence value = VarcharTypeDriver.getSliceValue(auxAddr, row, view);
                for (int i = 0, n = value.size() - Long.BYTES; i <= n; i += Long.BYTES) {
                    acc += value.longAt(i);
                }
            }
            return acc;
        }
    }

    private abstract static class BaseDecodeState {
        DirectIntList columns;
        ParquetPartitionDecoder decoder;
        RowGroupBuffers rowGroupBuffers;
        int rowGroupSize;
        private CairoEngine engine;
        private TableReader reader;
        private Path root;

        void closePartition() throws IOException {
            rowGroupBuffers = Misc.free(rowGroupBuffers);
            columns = Misc.free(columns);
            reader = Misc.free(reader);
            engine = Misc.free(engine);
            deleteTree(root);
            root = null;
        }

        void initPartition(
                String dirPrefix,
                int codecId,
                int dataPageSize,
                String createSql,
                String insertSql,
                String sentinelInsertSql,
                int decodeColumnType
        ) throws Exception {
            root = Files.createTempDirectory(dirPrefix);
            final CairoConfiguration configuration = new DefaultCairoConfiguration(root.toString()) {
                @Override
                public int getPartitionEncoderParquetCompressionCodec() {
                    return codecId;
                }

                @Override
                public int getPartitionEncoderParquetCompressionLevel() {
                    return codecId == ParquetCompression.COMPRESSION_ZSTD ? 1 : 0;
                }

                @Override
                public int getPartitionEncoderParquetDataPageSize() {
                    return dataPageSize;
                }

                @Override
                public int getPartitionEncoderParquetRowGroupSize() {
                    return ROW_GROUP_ROWS;
                }
            };
            engine = new CairoEngine(configuration);
            try (SqlExecutionContextImpl ctx = new SqlExecutionContextImpl(engine, 1)) {
                ctx.with(
                        configuration.getFactoryProvider().getSecurityContextFactory().getRootContext(),
                        null,
                        new Rnd(0x5f3759dfL, 0x2545f4914f6cdd1dL),
                        -1,
                        null
                );
                engine.execute(createSql, ctx);
                engine.execute(insertSql, ctx);
                // Sentinel day 2 so CONVERT converts day 1 to Parquet.
                engine.execute(sentinelInsertSql, ctx);
                engine.execute("ALTER TABLE t CONVERT PARTITION TO PARQUET WHERE ts < '2024-01-02'", ctx);
            }

            reader = engine.getReader("t");
            if (reader.getPartitionFormatFromMetadata(0) != PartitionFormat.PARQUET) {
                throw new IllegalStateException("partition 0 is not Parquet");
            }
            reader.openPartition(0);
            decoder = reader.getAndInitParquetPartitionDecoder(0);
            rowGroupSize = (int) decoder.metadata().getRowGroupSize(0);
            columns = new DirectIntList(2, MemoryTag.NATIVE_DEFAULT);
            columns.add(0);
            columns.add(decodeColumnType);
            rowGroupBuffers = new RowGroupBuffers(MemoryTag.NATIVE_PARQUET_PARTITION_DECODER);
        }
    }
}
