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

package io.questdb.test.cairo.parquet;

import io.questdb.PropertyKey;
import io.questdb.cairo.ParquetMetaFileReader;
import io.questdb.cairo.PartitionBy;
import io.questdb.cairo.PartitionCompactionScanJob;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableToken;
import io.questdb.cairo.TableUtils;
import io.questdb.std.MemoryTag;
import io.questdb.std.datetime.Clock;
import io.questdb.std.datetime.microtime.Micros;
import io.questdb.std.str.Path;
import io.questdb.test.AbstractCairoTest;
import io.questdb.test.tools.ParquetTestUtils;
import org.junit.Assert;
import org.junit.Test;

import java.util.Arrays;

/**
 * Verifies that schema-change O3 rewrites and compactions over existing Parquet
 * partitions safely re-encode array columns when
 * {@code cairo.partition.encoder.parquet.raw.array.encoding.enabled} has changed
 * since the partition was originally written (e.g. raw BYTE_ARRAY -> LIST or
 * LIST -> raw BYTE_ARRAY).
 */
public class ParquetArrayEncodingSwitchTest extends AbstractCairoTest {

    @Test
    public void testCompactionAfterAddColumnWhenRawArrayEncodingFlipped() throws Exception {
        testCompactionAfterAddColumn(true, false);
        testCompactionAfterAddColumn(false, true);
    }

    @Test
    public void testO3RewriteAfterAddColumnWhenRawArrayEncodingFlipped() throws Exception {
        testO3RewriteAfterAddColumn(true, false);
        testO3RewriteAfterAddColumn(false, true);
    }

    @Test
    public void testO3RewriteAfterAddColumnWhenRawArrayEncodingMatches() throws Exception {
        testO3RewriteAfterAddColumn(false, false);
        testO3RewriteAfterAddColumn(true, true);
    }

    @Test
    public void testO3RewriteAfterDropColumnWhenRawArrayEncodingFlipped() throws Exception {
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_RAW_ARRAY_ENCODING_ENABLED, "true");
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 4);
        assertMemoryLeak(() -> {
            final String table = "t_drop_flip";
            createMultiRowGroupPartition(table);

            setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_RAW_ARRAY_ENCODING_ENABLED, "false");
            execute("ALTER TABLE " + table + " DROP COLUMN extra");
            drainWalQueue();

            // O3 write into row group 2 triggers a schema-change rewrite while row groups 0 and 1 are untouched.
            execute("INSERT INTO " + table + " (v, arr, arr2, ts) VALUES "
                    + "(50, ARRAY[50.0, 50.5], ARRAY[[50.0, 2.0], [3.0, 50.25]], '2020-01-01T09:30:00.000000Z')");
            drainWalQueue();

            assertArraysMatch(table, 1, 2, 3, 4, 5, 6, 7, 8, 9, 50, 10, 11, 12);
            assertPartitionArrayMaxDefLevels(table, 1, 2, false);
            engine.releaseAllReaders();
            assertArraysMatch(table, 1, 2, 3, 4, 5, 6, 7, 8, 9, 50, 10, 11, 12);
        });
    }

    private static String expectedArrays(int... vs) {
        final int[] sorted = vs.clone();
        Arrays.sort(sorted);
        final StringBuilder sb = new StringBuilder("v\tarr\tarr2\n");
        for (int v : sorted) {
            sb.append(v).append("\t[").append(v).append(".0,").append(v).append(".5]\t[[")
                    .append(v).append(".0,2.0],[3.0,").append(v).append(".25]]\n");
        }
        return sb.toString();
    }

    private static String rowValues(int v, String ts) {
        return "(" + v + ", " + (v * 10) + ", ARRAY[" + v + ".0, " + v + ".5], ARRAY[[" + v + ".0, 2.0], [3.0, " + v + ".25]], '" + ts + "')";
    }

    private void assertArraysMatch(String table, int... vs) throws Exception {
        assertQuery("SELECT v, arr, arr2 FROM " + table + " WHERE ts IN '2020-01-01' ORDER BY v")
                .noLeakCheck()
                .returns(expectedArrays(vs));
    }

    private void assertPartitionArrayMaxDefLevels(String table, int arrColIdx, int arr2ColIdx, boolean expectRaw) {
        final TableToken token = engine.verifyTableName(table);
        final long partitionTs;
        final long nameTxn;
        final int timestampType;
        try (TableReader reader = engine.getReader(token)) {
            partitionTs = reader.getPartitionTimestampByIndex(0);
            nameTxn = reader.getTxFile().getPartitionNameTxn(0);
            timestampType = reader.getMetadata().getTimestampType();
        }
        try (Path path = new Path()) {
            path.of(configuration.getDbRoot()).concat(token);
            TableUtils.setPathForParquetPartition(path, timestampType, PartitionBy.DAY, partitionTs, nameTxn);
            final String parquetFilePath = path.toString();
            ParquetTestUtils.assertColumnMaxDefLevel(parquetFilePath, configuration.getFilesFacade(), arrColIdx, expectRaw ? 1 : 3);
            ParquetTestUtils.assertColumnMaxDefLevel(parquetFilePath, configuration.getFilesFacade(), arr2ColIdx, expectRaw ? 1 : 4);
        }
    }

    private void createMultiRowGroupPartition(String table) throws Exception {
        execute("CREATE TABLE " + table + " (v INT, extra INT, arr DOUBLE[], arr2 DOUBLE[][], ts TIMESTAMP) TIMESTAMP(ts) PARTITION BY DAY WAL");
        final StringBuilder sb = new StringBuilder("INSERT INTO " + table + " (v, extra, arr, arr2, ts) VALUES ");
        for (int i = 0; i < 12; i++) {
            sb.append(rowValues(i + 1, String.format("2020-01-01T%02d:00:00.000000Z", i))).append(", ");
        }
        sb.append(rowValues(99, "2020-01-02T00:00:00.000000Z"));
        execute(sb);
        drainWalQueue();
        execute("ALTER TABLE " + table + " CONVERT PARTITION TO PARQUET LIST '2020-01-01'");
        drainWalQueue();
    }

    private boolean partitionChunkHasNullCount(String table, int rowGroupIndex, int columnIndex) {
        final TableToken token = engine.verifyTableName(table);
        final long partitionTs;
        final long nameTxn;
        final int timestampType;
        try (TableReader reader = engine.getReader(token)) {
            partitionTs = reader.getPartitionTimestampByIndex(0);
            nameTxn = reader.getTxFile().getPartitionNameTxn(0);
            timestampType = reader.getMetadata().getTimestampType();
        }
        final ParquetMetaFileReader pmReader = new ParquetMetaFileReader();
        try (Path path = new Path()) {
            path.of(configuration.getDbRoot()).concat(token);
            final int dirLen = path.size();
            TableUtils.setPathForParquetPartition(path, timestampType, PartitionBy.DAY, partitionTs, nameTxn);
            final long parquetSize = configuration.getFilesFacade().length(path.$());
            TableUtils.setPathForParquetPartitionMetadata(path.trimTo(dirLen), timestampType, PartitionBy.DAY, partitionTs, nameTxn);
            final long addr = ParquetMetaFileReader.openAndMapRO(configuration.getFilesFacade(), path.$(), pmReader);
            Assert.assertTrue("failed to map _pm", addr != 0);
            try {
                Assert.assertTrue("failed to resolve _pm footer", pmReader.resolveFooter(parquetSize));
                return pmReader.hasChunkNullCount(rowGroupIndex, columnIndex);
            } finally {
                final long size = pmReader.getFileSize();
                pmReader.clear();
                configuration.getFilesFacade().munmap(addr, size, MemoryTag.MMAP_PARQUET_METADATA_READER);
            }
        }
    }

    private long partitionNameTxn(String table) {
        try (TableReader reader = engine.getReader(engine.verifyTableName(table))) {
            return reader.getTxFile().getPartitionNameTxn(0);
        }
    }

    private void testCompactionAfterAddColumn(boolean initialRaw, boolean afterRaw) throws Exception {
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_RAW_ARRAY_ENCODING_ENABLED, String.valueOf(initialRaw));
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 4);
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_O3_REWRITE_UNUSED_RATIO, "1.0");
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_O3_REWRITE_UNUSED_MAX_BYTES, Long.MAX_VALUE);
        setProperty(PropertyKey.CAIRO_PARTITION_COMPACTION_CHECK_INTERVAL, "0");
        setProperty(PropertyKey.CAIRO_PARTITION_COMPACTION_IDLE_TIMEOUT, "60m");
        assertMemoryLeak(() -> {
            final String table = "t_compact_" + initialRaw + "_" + afterRaw;
            createMultiRowGroupPartition(table);
            assertPartitionArrayMaxDefLevels(table, 2, 3, initialRaw);

            setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_RAW_ARRAY_ENCODING_ENABLED, String.valueOf(afterRaw));

            // In-place O3 merge into row group 1 with no schema change leaves dead bytes while keeping the original schema.
            execute("INSERT INTO " + table + " (v, extra, arr, arr2, ts) VALUES " + rowValues(60, "2020-01-01T05:30:00.000000Z"));
            drainWalQueue();
            assertArraysMatch(table, 1, 2, 3, 4, 5, 6, 60, 7, 8, 9, 10, 11, 12);
            assertPartitionArrayMaxDefLevels(table, 2, 3, initialRaw);

            execute("ALTER TABLE " + table + " ADD COLUMN k INT");
            drainWalQueue();
            engine.releaseInactive();

            final long nameTxnBefore = partitionNameTxn(table);
            final Clock twoHoursAhead = () -> configuration.getMicrosecondClock().getTicks() + 2 * Micros.HOUR_MICROS;
            try (PartitionCompactionScanJob job = new PartitionCompactionScanJob(engine, configuration.getFilesFacade(), twoHoursAhead)) {
                job.run();
            }
            engine.releaseInactive();

            final long nameTxnAfter = partitionNameTxn(table);
            Assert.assertNotEquals("expected partition compaction to advance nameTxn", nameTxnBefore, nameTxnAfter);

            assertArraysMatch(table, 1, 2, 3, 4, 5, 6, 60, 7, 8, 9, 10, 11, 12);
            assertPartitionArrayMaxDefLevels(table, 2, 3, afterRaw);
            engine.releaseAllReaders();
            assertArraysMatch(table, 1, 2, 3, 4, 5, 6, 60, 7, 8, 9, 10, 11, 12);

            execute("ALTER TABLE " + table + " CONVERT PARTITION TO NATIVE LIST '2020-01-01'");
            drainWalQueue();
            assertArraysMatch(table, 1, 2, 3, 4, 5, 6, 60, 7, 8, 9, 10, 11, 12);
        });
    }

    private void testO3RewriteAfterAddColumn(boolean initialRaw, boolean afterRaw) throws Exception {
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_RAW_ARRAY_ENCODING_ENABLED, String.valueOf(initialRaw));
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_STATISTICS_ENABLED, "true");
        setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_ROW_GROUP_SIZE, 4);
        assertMemoryLeak(() -> {
            final String table = "t_o3_" + initialRaw + "_" + afterRaw;
            createMultiRowGroupPartition(table);
            assertPartitionArrayMaxDefLevels(table, 2, 3, initialRaw);
            Assert.assertTrue(partitionChunkHasNullCount(table, 0, 0));

            setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_RAW_ARRAY_ENCODING_ENABLED, String.valueOf(afterRaw));
            // Disable statistics before the rewrite: raw-copied row groups (matching encoding)
            // preserve their existing chunk stats, while re-encoded row groups (flipped encoding)
            // are written without stats.
            setProperty(PropertyKey.CAIRO_PARTITION_ENCODER_PARQUET_STATISTICS_ENABLED, "false");
            execute("ALTER TABLE " + table + " ADD COLUMN k INT");
            execute("ALTER TABLE " + table + " ADD COLUMN arr_new DOUBLE[]");
            drainWalQueue();

            // O3 row inside row group 2 merges that group while row groups 0 and 1 are untouched by the O3 batch.
            execute("INSERT INTO " + table + " (v, extra, arr, arr2, ts) VALUES " + rowValues(50, "2020-01-01T09:30:00.000000Z"));
            drainWalQueue();

            Assert.assertEquals(
                    "untouched row group 0 must be raw-copied iff array encoding matches",
                    initialRaw == afterRaw,
                    partitionChunkHasNullCount(table, 0, 0)
            );
            Assert.assertFalse("merged row group 2 must be re-encoded without stats", partitionChunkHasNullCount(table, 2, 0));
            assertArraysMatch(table, 1, 2, 3, 4, 5, 6, 7, 8, 9, 50, 10, 11, 12);
            assertPartitionArrayMaxDefLevels(table, 2, 3, afterRaw);
            engine.releaseAllReaders();
            assertArraysMatch(table, 1, 2, 3, 4, 5, 6, 7, 8, 9, 50, 10, 11, 12);

            execute("ALTER TABLE " + table + " CONVERT PARTITION TO NATIVE LIST '2020-01-01'");
            drainWalQueue();
            assertArraysMatch(table, 1, 2, 3, 4, 5, 6, 7, 8, 9, 50, 10, 11, 12);
        });
    }
}
