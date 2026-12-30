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

package io.questdb.cairo;

import io.questdb.cairo.sql.PartitionFrameSource;
import io.questdb.log.Log;
import io.questdb.log.LogFactory;
import io.questdb.std.FilesFacade;
import io.questdb.std.MemoryTag;
import io.questdb.std.Unsafe;
import io.questdb.std.str.Path;

import static io.questdb.cairo.TableUtils.*;

/**
 * Package-private Delta storage helpers extracted from {@link TableWriter} (Parquet base timestamp
 * bounds and cold-Delta indexing).
 */
final class TableWriterDeltaSupport {
    private static final Log LOG = LogFactory.getLog(TableWriterDeltaSupport.class);

    private TableWriterDeltaSupport() {
    }

    static void addColdDeltaIndex(TableWriter writer, int columnIndex, long seqTxn, boolean isNewColumn) {
        final TxWriter txWriter = writer.getTxWriter();
        final PartitionDeltaWriter deltaWriter = writer.getPartitionDeltaWriter();
        final int partitionCount = txWriter.getPartitionCount();
        for (int partitionIndex = 0; partitionIndex < partitionCount; partitionIndex++) {
            if (deltaWriter == null || !txWriter.getPartitionHasDelta(partitionIndex)) {
                throw CairoException.critical(0).put("cannot index a Delta table partition without a catalog [table=")
                        .put(writer.getTableToken())
                        .put(", partitionTimestamp=").ts(writer.getTimestampType(), txWriter.getPartitionTimestampByIndex(partitionIndex))
                        .put(']');
            }
        }
        if (partitionCount > 0) {
            deltaWriter.addIndex(writer, columnIndex, seqTxn, isNewColumn);
        }
    }

    /**
     * Reads the timestamp bounds of a Delta partition's non-native physical base into
     * {@code outMinMaxAddr} (16 bytes: min then max). For Parquet bases, reads the metadata slot
     * selected by the catalog at its committed length; for self-contained {@link PartitionFrameSource#DELTA}
     * bases (no external files), writes the empty bounds {@code (Long.MAX_VALUE, Long.MIN_VALUE)} so
     * callers take bounds solely from {@link #readTimestampBounds}. Returns {@code false} without a
     * catalog or for a native base, which the caller reads as before.
     */
    static boolean readParquetBaseMinMaxTimestamps(
            TableWriter writer,
            int partitionIndex,
            PartitionFrameSource deltaBaseSource,
            ParquetMetaFileReader parquetMetaReader,
            Path tableRootPath,
            int tableRootLen,
            long outMinMaxAddr
    ) {
        final TxWriter txWriter = writer.getTxWriter();
        if (!txWriter.getPartitionHasDelta(partitionIndex)) {
            return false;
        }
        final PartitionDeltaWriter deltaWriter = writer.getPartitionDeltaWriter();
        if (deltaWriter == null) {
            return false;
        }
        deltaWriter.readBaseSource(writer, partitionIndex, deltaBaseSource);
        final int kind = deltaBaseSource.getKind();
        if (kind == PartitionFrameSource.DELTA) {
            Unsafe.getUnsafe().putLong(outMinMaxAddr, Long.MAX_VALUE);
            Unsafe.getUnsafe().putLong(outMinMaxAddr + Long.BYTES, Long.MIN_VALUE);
            return true;
        }
        if (kind != PartitionFrameSource.PARQUET
                && kind != PartitionFrameSource.REMOTE_PARQUET
                && kind != PartitionFrameSource.BASE_LOCAL_PARQUET) {
            return false;
        }
        // The catalog's base can sit in either slot and outgrow the _txn Parquet size.
        final FilesFacade ff = writer.getFilesFacade();
        final long committedBytes = deltaBaseSource.getMetadataCommittedBytes();
        final Path metaPath = Path.getThreadLocal2(tableRootPath).trimTo(tableRootLen);
        final long metadataNameTxn = kind == PartitionFrameSource.BASE_LOCAL_PARQUET
                ? txWriter.getPartitionNameTxn(partitionIndex)
                : deltaBaseSource.getPartitionNameTxn();
        setPathForNativePartition(
                metaPath,
                writer.getTimestampType(),
                writer.getPartitionBy(),
                txWriter.getPartitionTimestampByIndex(partitionIndex),
                metadataNameTxn
        );
        deltaBaseSource.appendBasePath(metaPath);
        metaPath.concat(deltaBaseSource.getMetadataSlot() == 0 ? PARQUET_METADATA_FILE_NAME : PARQUET_METADATA_B_FILE_NAME);
        final long fd = openRO(ff, metaPath.$(), LOG);
        final long addr;
        try {
            final long available = ff.length(fd);
            if (committedBytes <= 0 || available < committedBytes) {
                throw CairoException.critical(0)
                        .put("Parquet metadata is shorter than catalog prefix [path=").put(metaPath)
                        .put(", required=").put(committedBytes)
                        .put(", available=").put(available).put(']');
            }
            addr = mapRO(ff, fd, committedBytes, MemoryTag.MMAP_PARQUET_METADATA_READER);
        } finally {
            ff.close(fd);
        }
        // The committed prefix ends with the base's own footer.
        try {
            parquetMetaReader.of(addr, committedBytes);
            parquetMetaReader.resolveLastFooter(false);
            final int rowGroupCount = parquetMetaReader.getRowGroupCount();
            final int timestampIndex = parquetMetaReader.getDesignatedTimestampColumnIndex();
            if (rowGroupCount == 0) {
                Unsafe.getUnsafe().putLong(outMinMaxAddr, Long.MAX_VALUE);
                Unsafe.getUnsafe().putLong(outMinMaxAddr + Long.BYTES, Long.MIN_VALUE);
            } else {
                assert timestampIndex > -1;
                Unsafe.getUnsafe().putLong(outMinMaxAddr, parquetMetaReader.getRowGroupMinTimestamp(0, timestampIndex));
                Unsafe.getUnsafe().putLong(outMinMaxAddr + Long.BYTES, parquetMetaReader.getRowGroupMaxTimestamp(rowGroupCount - 1, timestampIndex));
            }
        } finally {
            parquetMetaReader.clear();
            ff.munmap(addr, committedBytes, MemoryTag.MMAP_PARQUET_METADATA_READER);
        }
        return true;
    }

    static void readTimestampBounds(TableWriter writer, int partitionIndex, long outMinMaxAddr) {
        final PartitionDeltaWriter deltaWriter = writer.getPartitionDeltaWriter();
        if (deltaWriter == null) {
            throw CairoException.critical(0)
                    .put("cannot read Delta timestamp bounds without a delta writer [table=").put(writer.getTableToken()).put(']');
        }
        deltaWriter.readTimestampBounds(writer, partitionIndex, outMinMaxAddr);
    }

    static void replaceColdDeltaIndexCovers(TableWriter writer, int columnIndex, long seqTxn) {
        final TxWriter txWriter = writer.getTxWriter();
        PartitionDeltaWriter deltaWriter = null;
        for (int partitionIndex = 0, n = txWriter.getPartitionCount(); partitionIndex < n; partitionIndex++) {
            if (!txWriter.getPartitionHasDelta(partitionIndex)) {
                continue;
            }
            if (deltaWriter == null) {
                deltaWriter = writer.getPartitionDeltaWriter();
                if (deltaWriter == null) {
                    return;
                }
            }
            deltaWriter.replaceIndexCovers(writer, partitionIndex, columnIndex, seqTxn);
        }
    }
}
