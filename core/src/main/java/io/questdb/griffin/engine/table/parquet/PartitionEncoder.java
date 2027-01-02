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

package io.questdb.griffin.engine.table.parquet;

import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.ParquetMetaFileReader;
import io.questdb.cairo.SymbolMapReader;
import io.questdb.cairo.TableColumnMetadata;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.TableReaderMetadata;
import io.questdb.cairo.vm.api.MemoryR;
import io.questdb.std.Os;
import io.questdb.std.str.Path;
import io.questdb.std.str.Utf8Sequence;
import org.jetbrains.annotations.TestOnly;

import static io.questdb.cairo.SymbolMapWriter.HEADER_SIZE;

public class PartitionEncoder {

    public static final double DEFAULT_BLOOM_FILTER_FPP = 0.01;
    public static final long DEFAULT_ROW_GROUP_MAX_BYTES = 256L * 1024L * 1024L;

    public static native boolean hasUnreferencedBytes(long fileAddr, long fileSize);

    public static native void closeStreamingParquetWriter(
            long writerPtr
    ) throws CairoException;

    /**
     * Creates a writer that encodes the frames it is given into a Parquet file a row group at a time.
     *
     * @param isSymbolDictionaryDense when true, the dictionary of each SYMBOL column chunk holds only the symbols its
     *                                rows use, and the file does not take dictionary indices for table symbol keys;
     *                                when false, the dictionary holds an entry for every key up to the largest one
     *                                the chunk uses
     */
    public static native long createStreamingParquetWriter(
            long allocator,
            int columnCount,
            long columnNamesPtr,
            int columnNamesSize,
            long columnMetadataPtr,
            int timestampIndex,
            boolean descending,
            long compressionCodec,
            boolean statisticsEnabled,
            boolean rawArrayEncoding,
            long rowGroupSize,
            long rowGroupMaxBytes,
            long dataPageSize,
            int version,
            long bloomFilterColumnIndexesPtr,
            int bloomFilterColumnCount,
            double bloomFilterFpp,
            double minCompressionRatio,
            boolean isSymbolDictionaryDense
    ) throws CairoException;

    public static void encode(PartitionDescriptor descriptor, Path destPath) {
        encodeWithOptions(
                descriptor,
                destPath,
                ParquetCompression.COMPRESSION_UNCOMPRESSED,
                true,
                false,
                0, // DEFAULT_ROW_GROUP_SIZE (512 * 512) rows
                0, // 0 = adaptive default (256 KiB varlen / 1 MiB fixed)
                ParquetVersion.PARQUET_VERSION_V1,
                0.0
        );
    }

    @TestOnly
    public static void encodeWithOptions(
            PartitionDescriptor descriptor,
            Path destPath,
            long compressionCodec,
            boolean statisticsEnabled,
            boolean rawArrayEncoding,
            long rowGroupSize,
            long dataPageSize,
            int version,
            double minCompressionRatio
    ) {
        encodeWithOptions(
                descriptor,
                destPath,
                compressionCodec,
                statisticsEnabled,
                rawArrayEncoding,
                rowGroupSize,
                dataPageSize,
                version,
                0,
                0,
                DEFAULT_BLOOM_FILTER_FPP,
                minCompressionRatio,
                -1,
                -1L,
                -1L
        );
    }

    public static long encodeWithOptions(
            PartitionDescriptor descriptor,
            Path destPath,
            long compressionCodec,
            boolean statisticsEnabled,
            boolean rawArrayEncoding,
            long rowGroupSize,
            long dataPageSize,
            int version,
            long bloomFilterColumnIndexesPtr,
            int bloomFilterColumnCount,
            double bloomFilterFpp,
            double minCompressionRatio,
            int parquetMetaFd,
            long squashTracker,
            long seqTxn
    ) {
        return encodeWithOptions(
                descriptor,
                destPath,
                compressionCodec,
                statisticsEnabled,
                rawArrayEncoding,
                rowGroupSize,
                DEFAULT_ROW_GROUP_MAX_BYTES,
                dataPageSize,
                version,
                bloomFilterColumnIndexesPtr,
                bloomFilterColumnCount,
                bloomFilterFpp,
                minCompressionRatio,
                parquetMetaFd,
                squashTracker,
                seqTxn,
                ParquetMetaFileReader.DEDUP_SORT_VERSION_UNSET,
                0,
                0,
                false
        );
    }

    public static long encodeWithOptions(
            PartitionDescriptor descriptor,
            Path destPath,
            long compressionCodec,
            boolean statisticsEnabled,
            boolean rawArrayEncoding,
            long rowGroupSize,
            long rowGroupMaxBytes,
            long dataPageSize,
            int version,
            long bloomFilterColumnIndexesPtr,
            int bloomFilterColumnCount,
            double bloomFilterFpp,
            double minCompressionRatio,
            int parquetMetaFd,
            long squashTracker,
            long seqTxn
    ) {
        return encodeWithOptions(
                descriptor,
                destPath,
                compressionCodec,
                statisticsEnabled,
                rawArrayEncoding,
                rowGroupSize,
                rowGroupMaxBytes,
                dataPageSize,
                version,
                bloomFilterColumnIndexesPtr,
                bloomFilterColumnCount,
                bloomFilterFpp,
                minCompressionRatio,
                parquetMetaFd,
                squashTracker,
                seqTxn,
                ParquetMetaFileReader.DEDUP_SORT_VERSION_UNSET,
                0,
                0,
                false
        );
    }

    /**
     * Encodes the partition with dedup sort metadata and default {@link #DEFAULT_ROW_GROUP_MAX_BYTES} cap.
     *
     * @param dedupSortVersion   the dedup version that {@code _pm} records for every row group, see
     *                           {@link ParquetMetaFileReader#getRowGroupDedupSortVersion}: the caller vouches that
     *                           the rows of the descriptor are in that order, unless {@code isDedupSortChecked}.
     *                           {@link ParquetMetaFileReader#DEDUP_SORT_VERSION_UNSET} makes no claim. Without a
     *                           {@code parquetMetaFd} nothing records it.
     * @param dedupKeyIdsPtr     the descriptor column ids of the version's non-timestamp dedup keys, in column id
     *                           order, see {@link io.questdb.cairo.TableUtils#collectDedupKeyIds}: {@code _pm} records
     *                           the keys of the first and last row of every row group with the claim
     * @param dedupKeyCount      the number of ids at {@code dedupKeyIdsPtr}
     * @param isDedupSortChecked whether each row group checks that its rows are in the key order of
     *                           {@code dedupSortVersion}, see {@link #isDedupKeyOrdered}, and claims it only then
     */
    public static long encodeWithOptions(
            PartitionDescriptor descriptor,
            Path destPath,
            long compressionCodec,
            boolean statisticsEnabled,
            boolean rawArrayEncoding,
            long rowGroupSize,
            long dataPageSize,
            int version,
            long bloomFilterColumnIndexesPtr,
            int bloomFilterColumnCount,
            double bloomFilterFpp,
            double minCompressionRatio,
            int parquetMetaFd,
            long squashTracker,
            long seqTxn,
            long dedupSortVersion,
            long dedupKeyIdsPtr,
            int dedupKeyCount,
            boolean isDedupSortChecked
    ) {
        return encodeWithOptions(
                descriptor,
                destPath,
                compressionCodec,
                statisticsEnabled,
                rawArrayEncoding,
                rowGroupSize,
                DEFAULT_ROW_GROUP_MAX_BYTES,
                dataPageSize,
                version,
                bloomFilterColumnIndexesPtr,
                bloomFilterColumnCount,
                bloomFilterFpp,
                minCompressionRatio,
                parquetMetaFd,
                squashTracker,
                seqTxn,
                dedupSortVersion,
                dedupKeyIdsPtr,
                dedupKeyCount,
                isDedupSortChecked
        );
    }

    public static long encodeWithOptions(
            PartitionDescriptor descriptor,
            Path destPath,
            long compressionCodec,
            boolean statisticsEnabled,
            boolean rawArrayEncoding,
            long rowGroupSize,
            long rowGroupMaxBytes,
            long dataPageSize,
            int version,
            long bloomFilterColumnIndexesPtr,
            int bloomFilterColumnCount,
            double bloomFilterFpp,
            double minCompressionRatio,
            int parquetMetaFd,
            long squashTracker,
            long seqTxn,
            long dedupSortVersion,
            long dedupKeyIdsPtr,
            int dedupKeyCount,
            boolean isDedupSortChecked
    ) {
        return encodeWithOptions(
                descriptor,
                destPath,
                compressionCodec,
                statisticsEnabled,
                rawArrayEncoding,
                rowGroupSize,
                rowGroupMaxBytes,
                dataPageSize,
                version,
                bloomFilterColumnIndexesPtr,
                bloomFilterColumnCount,
                bloomFilterFpp,
                minCompressionRatio,
                parquetMetaFd,
                squashTracker,
                seqTxn,
                dedupSortVersion,
                dedupKeyIdsPtr,
                dedupKeyCount,
                isDedupSortChecked,
                false
        );
    }

    public static long encodeWithOptions(
            PartitionDescriptor descriptor,
            Path destPath,
            long compressionCodec,
            boolean statisticsEnabled,
            boolean rawArrayEncoding,
            long rowGroupSize,
            long rowGroupMaxBytes,
            long dataPageSize,
            int version,
            long bloomFilterColumnIndexesPtr,
            int bloomFilterColumnCount,
            double bloomFilterFpp,
            double minCompressionRatio,
            int parquetMetaFd,
            long squashTracker,
            long seqTxn,
            long dedupSortVersion,
            long dedupKeyIdsPtr,
            int dedupKeyCount,
            boolean isDedupSortChecked,
            boolean byteStreamSplitEnabled
    ) {
        assert bloomFilterColumnCount >= 0;
        assert dedupKeyCount == 0 || dedupKeyIdsPtr != 0;
        assert bloomFilterColumnCount == 0 || bloomFilterColumnIndexesPtr != 0;
        assert bloomFilterColumnCount == 0 || (bloomFilterFpp > 0.0 && bloomFilterFpp < 1.0);

        final Utf8Sequence tableName = descriptor.getTableName();
        final int columnCount = descriptor.getColumnCount();
        final long partitionSize = descriptor.getPartitionRowCount();
        final int timestampIndex = descriptor.getTimestampIndex();
        try {
            return encodePartition(  // throws CairoException on error
                    tableName.ptr(),
                    tableName.size(),
                    columnCount,
                    descriptor.getColumnNamesPtr(),
                    descriptor.getColumnNamesLen(),
                    descriptor.getColumnDataPtr(),
                    descriptor.getColumnDataLen(),
                    timestampIndex,
                    partitionSize,
                    destPath.ptr(),
                    destPath.size(),
                    compressionCodec,
                    statisticsEnabled,
                    rawArrayEncoding,
                    rowGroupSize,
                    rowGroupMaxBytes,
                    dataPageSize,
                    version,
                    bloomFilterColumnIndexesPtr,
                    bloomFilterColumnCount,
                    bloomFilterFpp,
                    minCompressionRatio,
                    parquetMetaFd,
                    squashTracker,
                    seqTxn,
                    dedupSortVersion,
                    dedupKeyIdsPtr,
                    dedupKeyCount,
                    isDedupSortChecked,
                    byteStreamSplitEnabled
            );
        } finally {
            descriptor.clear();
        }
    }

    public static native long finishStreamingParquetWrite(long writerPtr) throws CairoException;

    /**
     * Whether the rows of the descriptor are in the key order of a dedup version within each designated timestamp:
     * the timestamps ascend, and the rows of one timestamp ascend by the non-timestamp dedup keys, the descriptor
     * columns with the given ids in that order, compared as WAL apply compares them. Equal keys may follow each
     * other. A key column the descriptor does not hold fails the check. Reads only the timestamp and the keys, and
     * the keys only of rows that share their timestamp with the row before them; leaves the descriptor as it is.
     *
     * @param keyIdsPtr the descriptor column ids of the non-timestamp dedup keys, in column id order, see
     *                  {@link io.questdb.cairo.TableUtils#collectDedupKeyIds}
     * @param keyCount  the number of ids at {@code keyIdsPtr}
     */
    public static boolean isDedupKeyOrdered(PartitionDescriptor descriptor, long keyIdsPtr, int keyCount) {
        assert keyCount == 0 || keyIdsPtr != 0;
        final Utf8Sequence tableName = descriptor.getTableName();
        return isDedupKeyOrdered(
                tableName.ptr(),
                tableName.size(),
                descriptor.getColumnCount(),
                descriptor.getColumnNamesPtr(),
                descriptor.getColumnNamesLen(),
                descriptor.getColumnDataPtr(),
                descriptor.getColumnDataLen(),
                descriptor.getTimestampIndex(),
                descriptor.getPartitionRowCount(),
                keyIdsPtr,
                keyCount
        );
    }

    public static void populateEmptyPartition(TableReader tableReader, PartitionDescriptor descriptor) throws CairoException {
        final TableReaderMetadata metadata = tableReader.getMetadata();
        final int readerTimestampIndex = metadata.getTimestampIndex();
        final int timestampIndex = readerTimestampIndex >= 0 ? metadata.getWriterIndex(readerTimestampIndex) : -1;
        descriptor.of(tableReader.getTableToken().getTableName(), 0, timestampIndex);
        for (int i = 0, n = metadata.getColumnCount(); i < n; i++) {
            final int columnType = metadata.getColumnType(i);
            if (columnType > 0) {
                final TableColumnMetadata columnMetadata = metadata.getColumnMetadata(i);
                descriptor.addColumn(
                        metadata.getColumnName(i),
                        columnType,
                        columnMetadata.getWriterIndex(),
                        0,
                        0,
                        0,
                        0,
                        0,
                        0,
                        0,
                        columnMetadata.getParquetEncodingConfig()
                );
            }
        }
    }

    public static void populateFromTableReader(TableReader tableReader, PartitionDescriptor descriptor, int partitionIndex) throws CairoException {
        final long partitionSize = tableReader.openPartition(partitionIndex);
        assert partitionSize != 0;
        final TableReaderMetadata metadata = tableReader.getMetadata();
        final int readerTimestampIndex = metadata.getTimestampIndex();
        final int timestampIndex = readerTimestampIndex >= 0 ? metadata.getWriterIndex(readerTimestampIndex) : -1;
        descriptor.of(tableReader.getTableToken().getTableName(), partitionSize, timestampIndex);
        final int columnCount = metadata.getColumnCount();
        final int columnBase = tableReader.getColumnBase(partitionIndex);
        for (int i = 0; i < columnCount; i++) {
            final String columnName = metadata.getColumnName(i);
            final int columnType = metadata.getColumnType(i);
            if (columnType > 0) {
                final int columnId = metadata.getColumnMetadata(i).getWriterIndex();
                final long colTop = Math.min(tableReader.getColumnTop(columnBase, i), partitionSize);

                final int primaryIndex = TableReader.getPrimaryColumnIndex(columnBase, i);
                final MemoryR primaryMem = tableReader.getColumn(primaryIndex);

                if (primaryMem == null) {
                    throw CairoException.critical(CairoException.ERRNO_FILE_DOES_NOT_EXIST)
                            .put("could not map primary mem for column [table=").put(metadata.getTableToken())
                            .put(", primaryIndex=").put(primaryIndex)
                            .put(']');
                }

                final int parquetEncodingConfig = metadata.getColumnMetadata(i).getParquetEncodingConfig();
                if (ColumnType.isSymbol(columnType)) {
                    SymbolMapReader symbolMapReader = tableReader.getSymbolMapReader(i);
                    final MemoryR symbolValuesMem = symbolMapReader.getSymbolValuesColumn();
                    final MemoryR symbolOffsetsMem = symbolMapReader.getSymbolOffsetsColumn();
                    int encodeColumnType = columnType;
                    if (!symbolMapReader.containsNullValue()) {
                        encodeColumnType |= Integer.MIN_VALUE;
                    }
                    descriptor.addColumn(
                            columnName,
                            encodeColumnType,
                            columnId,
                            colTop,
                            primaryMem.addressOf(0),
                            primaryMem.size(),
                            symbolValuesMem.addressOf(0),
                            symbolValuesMem.size(),
                            symbolOffsetsMem.addressOf(HEADER_SIZE),
                            symbolMapReader.getSymbolCount(),
                            parquetEncodingConfig
                    );
                } else if (ColumnType.isVarSize(columnType)) {
                    final MemoryR secondaryMem = tableReader.getColumn(primaryIndex + 1);
                    descriptor.addColumn(
                            columnName,
                            columnType,
                            columnId,
                            colTop,
                            primaryMem.addressOf(0),
                            primaryMem.size(),
                            secondaryMem.addressOf(0),
                            secondaryMem.size(),
                            0,
                            0,
                            parquetEncodingConfig
                    );
                } else {
                    descriptor.addColumn(
                            columnName,
                            columnType,
                            columnId,
                            colTop,
                            primaryMem.addressOf(0),
                            primaryMem.size(),
                            0,
                            0,
                            0,
                            0,
                            parquetEncodingConfig
                    );
                }
            }
        }
    }

    public static native long writeStreamingParquetChunk(
            long writerPtr,
            long columnDataPtr,
            long rowCount
    ) throws CairoException;

    /**
     * Decodes a row group of a locally mapped Parquet file and queues it for the streaming writer.
     *
     * @param parquetColumnsPtr  address of one int per writer column: the index of the file column
     *                           that holds the writer column's data, or -1 for a column the file
     *                           lacks, which the writer writes as NULL
     * @param parquetColumnCount the number of ints at {@code parquetColumnsPtr}, the writer's column count
     */
    public static native long writeStreamingParquetChunkFromRowGroup(
            long writerPtr,
            long allocatorPtr,
            long columnDataPtr,
            long sourceParquetAddr,
            long sourceParquetSize,
            long parquetColumnsPtr,
            int parquetColumnCount,
            int rowGroupIndex,
            int rowGroupLo,
            int rowGroupHi
    ) throws CairoException;

    /**
     * Queues a row group the caller decoded for the streaming writer, copying the decoded buffers.
     *
     * @param rowGroupBuffersPtr the buffers of the file columns of the {@code parquetColumnsPtr}
     *                           entries other than -1, decoded in writer column order
     * @param parquetColumnsPtr  as for {@link #writeStreamingParquetChunkFromRowGroup}
     * @param parquetColumnCount as for {@link #writeStreamingParquetChunkFromRowGroup}
     */
    public static native long writeStreamingParquetChunkFromRowGroupBuffers(
            long writerPtr,
            long allocatorPtr,
            long symbolDataPtr,
            long rowGroupBuffersPtr,
            long parquetColumnsPtr,
            int parquetColumnCount,
            int rowCount
    ) throws CairoException;

    private static native long encodePartition(
            long tableNamePtr,
            int tableNameSize,
            int columnCount,
            long columnNamesPtr,
            int columnNamesSize,
            long columnDataPtr,
            long columnDataSize,
            int timestampIndex,
            long rowCount,
            long destPathPtr,
            int destPathLength,
            long compressionCodec,
            boolean statisticsEnabled,
            boolean rawArrayEncoding,
            long rowGroupSize,
            long rowGroupMaxBytes,
            long dataPageSize,
            int version,
            long bloomFilterColumnIndexesPtr,
            int bloomFilterColumnCount,
            double bloomFilterFpp,
            double minCompressionRatio,
            int parquetMetaFd,
            long squashTracker,
            long seqTxn,
            long dedupSortVersion,
            long dedupKeyIdsPtr,
            int dedupKeyCount,
            boolean isDedupSortChecked,
            boolean byteStreamSplitEnabled
    ) throws CairoException;

    private static native boolean isDedupKeyOrdered(
            long tableNamePtr,
            int tableNameSize,
            int columnCount,
            long columnNamesPtr,
            int columnNamesSize,
            long columnDataPtr,
            long columnDataSize,
            int timestampIndex,
            long rowCount,
            long keyIdsPtr,
            int keyCount
    ) throws CairoException;

    static {
        Os.init();
    }
}
