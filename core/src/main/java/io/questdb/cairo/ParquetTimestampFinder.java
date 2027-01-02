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

import io.questdb.griffin.engine.table.parquet.ParquetPartitionDecoder;
import io.questdb.griffin.engine.table.parquet.RowGroupBuffers;
import io.questdb.std.DirectIntList;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.Mutable;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Unsafe;
import io.questdb.std.Vect;
import org.jetbrains.annotations.Nullable;

import static io.questdb.std.Vect.BIN_SEARCH_SCAN_DOWN;

public class ParquetTimestampFinder implements TimestampFinder, Mutable, QuietCloseable {
    // Power of two. Sized so a sparse key's block decode stays close to a single-row decode.
    private static final int TIMESTAMP_BLOCK_ROWS = 4096;
    private final ParquetPartitionDecoder partitionDecoder; // the decoder is managed externally
    private final RowGroupBuffers rowGroupBuffers = new RowGroupBuffers(MemoryTag.NATIVE_PARQUET_PARTITION_DECODER, true);
    private final DirectIntList timestampIdAndType = new DirectIntList(2, MemoryTag.NATIVE_DEFAULT);
    // Partition rows [lo, hi) of the timestamps held in rowGroupBuffers. Valid across prepare()
    // while the partition's file is unchanged, so repeated searches reuse one decode.
    private long blockRowHi;
    private long blockRowLo;
    private long maxTimestampUpperBound;
    private long minTimestampLowerBound;
    private int partitionIndex = -1;
    private TableReader reader;
    private long rowCount;
    private TableToken tableToken;
    private int timestampIndex;

    public ParquetTimestampFinder(ParquetPartitionDecoder partitionDecoder) {
        this.partitionDecoder = partitionDecoder;
    }

    @Override
    public void clear() {
        partitionIndex = -1;
        rowCount = 0;
        tableToken = null;
    }

    @Override
    public void close() {
        setMemoryTracker(null);
        Misc.free(timestampIdAndType);
        clear();
    }

    @Override
    public long countBefore(long timestamp) {
        return countBefore(timestamp, 0, rowCount - 1);
    }

    @Override
    public long countBefore(long timestamp, long rowLo, long rowHi) {
        if (rowLo > rowHi) {
            return rowLo;
        }
        // Row group statistics answer whole-partition bounds without a native search when inlined stats exist.
        if (rowCount == 0 || timestamp == Long.MIN_VALUE) {
            return 0;
        }
        final ParquetMetaFileReader meta = partitionDecoder.metadata();
        final int tsCol = timestampIdAndType.get(0);
        final int rowGroupCount = meta.getRowGroupCount();
        if (rowGroupCount > 0) {
            if (meta.hasInlinedMinStat(0, tsCol) && minTimestampExact() >= timestamp) {
                return 0;
            }
            if (meta.hasInlinedMaxStat(rowGroupCount - 1, tsCol) && maxTimestampExact() < timestamp) {
                return rowCount;
            }
        }
        return findTimestamp(timestamp - 1, rowLo, rowHi) + 1;
    }

    @Override
    public long countThrough(long timestamp) {
        return countThrough(timestamp, 0, rowCount - 1);
    }

    @Override
    public long countThrough(long timestamp, long rowLo, long rowHi) {
        if (rowLo > rowHi) {
            return rowLo;
        }
        if (rowCount == 0) {
            return 0;
        }
        final ParquetMetaFileReader meta = partitionDecoder.metadata();
        final int tsCol = timestampIdAndType.get(0);
        final int rowGroupCount = meta.getRowGroupCount();
        if (rowGroupCount > 0) {
            if (meta.hasInlinedMaxStat(rowGroupCount - 1, tsCol) && maxTimestampExact() <= timestamp) {
                return rowCount;
            }
            // Row group statistics show no row at or before the bound, e.g. an interval before the rows.
            if (meta.hasInlinedMinStat(0, tsCol) && minTimestampExact() > timestamp) {
                return 0;
            }
        }
        return findTimestamp(timestamp, rowLo, rowHi) + 1;
    }

    public long findTimestamp(long value, long rowLo, long rowHi) {
        final ParquetMetaFileReader metadata = partitionDecoder.metadata();
        final int rowGroupCount = metadata.getRowGroupCount();

        // First, find row group containing the timestamp.
        final long encodedIndex;
        try {
            encodedIndex = partitionDecoder.findRowGroupByTimestamp(value, rowLo, rowHi, timestampIdAndType.get(0));
        } catch (CairoException ex) {
            partitionDecoder.classifyReadFailure(ex);
            throw ex;
        }
        final int rowGroupIndex = ParquetPartitionDecoder.decodeRowGroupIndex(encodedIndex);
        final boolean noNeedToDecode = ParquetPartitionDecoder.decodeNoNeedToDecodeFlag(encodedIndex);
        if (rowGroupIndex == -1 && noNeedToDecode) {
            // timestamp is to the left of the first row group
            return rowLo - 1;
        }
        if (rowGroupIndex == rowGroupCount - 1 && noNeedToDecode) {
            // timestamp is at the end of the last row group
            // or between the last group and the previous one
            return rowHi;
        }

        // Next, decode it and do binary search.
        long offset = 0;
        for (int i = 0; i < rowGroupCount; i++) {
            if (i == rowGroupIndex) {
                if (noNeedToDecode) {
                    // right boundary of row group rowGroupIndex
                    // or between row groups rowGroupIndex and rowGroupIndex+1
                    return Math.max(rowLo, offset + metadata.getRowGroupSize(i)) - 1;
                }
                break;
            }
            offset += metadata.getRowGroupSize(i);
        }

        // Looks like we have to decode the row group.
        final long rowGroupRowLo = Math.max(rowLo - offset, 0);
        final long rowGroupRowHi = Math.min(rowHi - offset, metadata.getRowGroupSize(rowGroupIndex) - 1);
        assert rowGroupRowLo <= rowGroupRowHi;
        // A range the last decode covers needs no decode: repeated interval searches narrow
        // within one row group, e.g. backward intervals sharing rowLo = 0 and a shrinking rowHi.
        final long searchRowLo = offset + rowGroupRowLo;
        final long searchRowHi = offset + rowGroupRowHi;
        if (searchRowLo < blockRowLo || searchRowHi >= blockRowHi) {
            blockRowHi = 0;
            decodeTimestamps(
                    rowGroupIndex,
                    (int) rowGroupRowLo,
                    (int) (rowGroupRowHi + 1) // exclusive
            );
            blockRowLo = searchRowLo;
            blockRowHi = searchRowHi + 1;
        }

        // At last, we can do binary search.
        long idx = Vect.binarySearch64Bit(
                rowGroupBuffers.getChunkDataPtr(0),
                value,
                searchRowLo - blockRowLo,
                searchRowHi - blockRowLo,
                BIN_SEARCH_SCAN_DOWN
        );
        if (idx < 0) {
            idx = -idx - 2;
        }
        return idx + blockRowLo;
    }

    @Override
    public long maxTimestampUpperBound() {
        return maxTimestampUpperBound;
    }

    public long maxTimestampExact() {
        final int rowGroupCount = partitionDecoder.metadata().getRowGroupCount();
        assert rowGroupCount > 0;
        return partitionDecoder.rowGroupMaxTimestamp(rowGroupCount - 1, timestampIdAndType.get(0));
    }

    @Override
    public long minTimestampLowerBound() {
        return minTimestampLowerBound;
    }

    public long minTimestampExact() {
        return partitionDecoder.rowGroupMinTimestamp(0, timestampIdAndType.get(0));
    }

    public ParquetTimestampFinder of(TableReader reader, int partitionIndex, int timestampIndex, long rowCount) {
        // A freed _pm address can come back for another partition, so prepare()'s address check can't tell them apart.
        if (partitionIndex != this.partitionIndex || reader != this.reader) {
            blockRowHi = 0;
        }
        this.partitionIndex = partitionIndex;
        this.reader = reader;
        this.rowCount = rowCount;
        this.timestampIndex = timestampIndex;
        this.minTimestampLowerBound = reader.getPartitionMinTimestampFromMetadata(partitionIndex);
        this.maxTimestampUpperBound = reader.getPartitionMaxTimestampFromMetadata(partitionIndex);
        tableToken = reader.getTableToken();
        return this;
    }

    public ParquetTimestampFinder of(TableReader reader, int partitionIndex, int timestampIndex) {
        return of(reader, partitionIndex, timestampIndex, reader.getPartitionRowCountFromMetadata(partitionIndex));
    }

    public void setMemoryTracker(@Nullable MemoryTracker memoryTracker) {
        // The native allocator is captured when RowGroupBuffers opens. Release any
        // allocation charged to the previous query before binding a reused finder.
        blockRowHi = 0;
        rowGroupBuffers.close();
        rowGroupBuffers.setMemoryTracker(memoryTracker);
    }

    @Override
    public void prepare() {
        if (rowCount == 0) {
            return;
        }
        ParquetPartitionDecoder decoder = reader.getAndInitParquetPartitionDecoder(partitionIndex);
        if (partitionDecoder.getParquetMetaAddr() != decoder.getParquetMetaAddr()
                || partitionDecoder.getParquetMetaSize() != decoder.getParquetMetaSize()) {
            blockRowHi = 0;
        }
        try {
            partitionDecoder.of(decoder);
        } catch (CairoException ex) {
            partitionDecoder.classifyReadFailure(ex);
            throw ex;
        }
        rowGroupBuffers.reopen();

        int writerIndex = reader.getMetadata().getWriterIndex(timestampIndex);
        int parquetTimestampIndex = findTimestampIndex(partitionDecoder.metadata(), writerIndex);
        if (parquetTimestampIndex == -1) {
            throw CairoException.critical(0).put("missing timestamp column in parquet partition [table=").put(tableToken)
                    .put(", partitionIndex=").put(partitionIndex)
                    .put(", timestampIndex=").put(timestampIndex)
                    .put(']');
        }
        timestampIdAndType.reopen();
        timestampIdAndType.clear();
        timestampIdAndType.add(parquetTimestampIndex);
        timestampIdAndType.add(reader.getMetadata().getColumnType(timestampIndex));
    }

    public long timestampAt(long rowIndex) {
        if (rowIndex >= blockRowLo && rowIndex < blockRowHi) {
            return Unsafe.getLong(rowGroupBuffers.getChunkDataPtr(0) + (rowIndex - blockRowLo) * Long.BYTES);
        }
        // Here we find the row group to which the given row belongs and decode its aligned block into a buffer.
        final ParquetMetaFileReader metadata = partitionDecoder.metadata();
        long rowCount = 0;
        for (int rowGroupIndex = 0, n = metadata.getRowGroupCount(); rowGroupIndex < n; rowGroupIndex++) {
            long size = metadata.getRowGroupSize(rowGroupIndex);
            if (rowIndex >= rowCount && rowIndex < rowCount + size) {
                final int relRow = (int) (rowIndex - rowCount);
                // Designated timestamps are ordered. A backward interval scan can read the
                // last timestamp of a row group directly from its exact maximum.
                if (relRow == size - 1 && metadata.hasInlineMaxStat(rowGroupIndex, timestampIdAndType.get(0))) {
                    return metadata.getRowGroupMaxTimestamp(rowGroupIndex, timestampIdAndType.get(0));
                }
                final int rowLo = relRow & -TIMESTAMP_BLOCK_ROWS;
                final int rowHi = (int) Math.min(rowLo + TIMESTAMP_BLOCK_ROWS, size);
                blockRowHi = 0;
                decodeTimestamps(rowGroupIndex, rowLo, rowHi);
                blockRowLo = rowCount + rowLo;
                blockRowHi = rowCount + rowHi;
                return Unsafe.getLong(rowGroupBuffers.getChunkDataPtr(0) + (rowIndex - blockRowLo) * Long.BYTES);
            }
            rowCount += size;
        }
        throw CairoException.critical(0).put("index out of bounds when reading timestamp value in parquet partition [table=").put(tableToken)
                .put(", rowIndex=").put(rowIndex)
                .put(", partitionIndex=").put(partitionIndex)
                .put(']');
    }

    private void decodeTimestamps(int rowGroupIndex, int rowLo, int rowHi) {
        try {
            partitionDecoder.decodeRowGroup(rowGroupBuffers, timestampIdAndType, rowGroupIndex, rowLo, rowHi);
        } catch (CairoException ex) {
            partitionDecoder.classifyReadFailure(ex);
            throw ex;
        }
    }

    private static int findTimestampIndex(ParquetMetaFileReader metadata, int timestampIndex) {
        for (int i = 0, n = metadata.getColumnCount(); i < n; i++) {
            if (metadata.getColumnId(i) == timestampIndex) {
                return i;
            }
        }
        return -1;
    }
}
