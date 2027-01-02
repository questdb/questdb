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

package io.questdb.griffin.engine.table;

import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnVersionReader;
import io.questdb.cairo.ParquetMetaFileReader;
import io.questdb.cairo.PartitionGeometry;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.map.Map;
import io.questdb.cairo.sql.PageFrame;
import io.questdb.cairo.sql.PageFrameAddressCache;
import io.questdb.cairo.sql.PartitionFormat;
import io.questdb.cairo.sql.PartitionFrame;
import io.questdb.cairo.sql.PartitionFrameState;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.std.IntList;
import io.questdb.std.LongList;
import io.questdb.std.ObjList;
import io.questdb.std.Rows;
import org.jetbrains.annotations.Nullable;

public class FwdTableReaderPageFrameCursor extends AbstractTableReaderPageFrameCursor {
    // Track the lowest partition index that has not been released yet
    private int lowestOpenPartitionIndex = 0;

    public FwdTableReaderPageFrameCursor(
            IntList columnIndexes,
            IntList columnSizeShifts,
            @Nullable ObjList<PushdownFilterCondition> pushdownFilterConditions,
            int sharedQueryWorkerCount
    ) {
        super(columnIndexes, columnSizeShifts, pushdownFilterConditions, sharedQueryWorkerCount);
    }

    public static long calculatePageFrameRowLimit(
            long partitionLo,
            long partitionHi,
            long pageFrameMinRows,
            long pageFrameMaxRows,
            int sharedQueryWorkerCount
    ) {
        return NativeFrameBoundaries.calculatePageFrameRowLimit(
                partitionLo,
                partitionHi,
                pageFrameMinRows,
                pageFrameMaxRows,
                sharedQueryWorkerCount
        );
    }

    @Override
    public @Nullable PageFrame next(long skipTarget) {
        while (true) {
            if (reenterPartitionFrame) {
                if (reenterParquetDecoder != null || reenterPartitionFrameState != 0) {
                    final TableReaderPageFrame result = reenterPartitionFormat == PartitionFormat.PARQUET
                            ? computeParquetFrame(reenterPartitionLo, reenterPartitionHi)
                            : computeNativeDeltaFrame(reenterPartitionLo, reenterPartitionHi);
                    if (result != null) {
                        return result;
                    }
                    continue;
                } else {
                    return computeNativeFrame(reenterPartitionLo, reenterPartitionHi, skipTarget);
                }
            }

            final boolean isPushdownActive = hasActivePushdownFilter();
            final PartitionFrame partitionFrame = isPushdownActive
                    ? partitionFrameCursor.next(skipTarget, true)
                    : partitionFrameCursor.next(skipTarget);
            if (partitionFrame != null) {
                reenterPartitionIndex = partitionFrame.getPartitionIndex();
                final long lo = partitionFrame.getRowLo();
                final long hi = partitionFrame.getRowHi();
                if (hi <= lo) {
                    continue;
                }
                final long partitionFrameState = partitionFrame.getPartitionFrameState();
                final boolean hasCustomFrames = partitionFrameState != 0;
                final boolean isPrunedParquet = isPushdownActive && partitionFrame.getPartitionFormat() == PartitionFormat.PARQUET;

                if (skipTarget > 0 && hi - lo <= skipTarget && !hasCustomFrames && !isPrunedParquet) {
                    return populateSkipSkeletonFrame(partitionFrame, lo, hi);
                }
                final TableReaderPageFrame result = nextSlow(partitionFrame, lo, hi, skipTarget);
                if (result != null) {
                    return result;
                }
                continue;
            }
            return null;
        }
    }

    @Override
    public void releaseOpenPartitions() {
        // Guard against being called before next() when no partitions need releasing.
        if (lowestOpenPartitionIndex >= reenterPartitionIndex) {
            return;
        }
        // Close all partitions from lowestOpenPartitionIndex up to (but not including) current partition
        for (int i = lowestOpenPartitionIndex; i < reenterPartitionIndex; i++) {
            reader.closePartitionByIndex(i);
        }
        lowestOpenPartitionIndex = reenterPartitionIndex;
    }

    @Override
    public boolean skipToCachedFrame(PageFrameAddressCache cache, int frameIndex) {
        if (!reenterPartitionFrame || hasActivePushdownFilter() || rampFirstFrameRowCount > 0) {
            return false;
        }
        final byte format = cache.getFrameFormat(frameIndex);
        if (format != reenterPartitionFormat) {
            return false;
        }
        if (format == PartitionFormat.PARQUET) {
            if (reenterParquetDecoder == null || cache.getParquetDecoder(frameIndex) != reenterParquetDecoder) {
                return false;
            }
        } else if (format != PartitionFormat.NATIVE || reenterPartitionFrameState == 0) {
            return false;
        }
        final long rowId = cache.getRowIdOffset(frameIndex);
        final long lo = Rows.toLocalRowID(rowId);
        final long frameSize = cache.getFrameSize(frameIndex);
        final long hi = lo + frameSize;
        if (Rows.toPartitionIndex(rowId) != reenterPartitionIndex || frameSize <= 0 || lo < reenterPartitionLo || hi > reenterPartitionHi) {
            return false;
        }
        final int rowGroupIndex = cache.getParquetRowGroup(frameIndex);
        final long frameRowLo = cache.getPartitionFrameRowLo(frameIndex);
        final long frameRowHi = cache.getPartitionFrameRowHi(frameIndex);
        if (rowGroupIndex < cachedRowGroupIndex || frameRowLo < 0 || frameRowHi - frameRowLo != frameSize || lo < frameRowLo) {
            return false;
        }
        long baseRowStart = cachedBaseRowStart;
        if (reenterPartitionFrameState != 0) {
            if (rowGroupIndex >= PartitionFrameState.getWindowCount(reenterPartitionFrameState)) {
                return false;
            }
            if (PartitionFrameState.requiresMaterialization(reenterPartitionFrameState, rowGroupIndex)
                    && cache.getPartitionFrameState(frameIndex) != reenterPartitionFrameState) {
                return false;
            }
            if (frameRowHi > PartitionFrameState.getLogicalRowCount(reenterPartitionFrameState, rowGroupIndex)) {
                return false;
            }
            if (format == PartitionFormat.NATIVE) {
                for (int w = cachedRowGroupIndex; w < rowGroupIndex; w++) {
                    baseRowStart = Math.addExact(baseRowStart, PartitionFrameState.getBaseRowCount(reenterPartitionFrameState, w));
                }
            }
        } else {
            final ParquetMetaFileReader metadata = reenterParquetDecoder.metadata();
            if (rowGroupIndex >= metadata.getRowGroupCount() || frameRowHi > metadata.getRowGroupSize(rowGroupIndex)) {
                return false;
            }
        }
        reenterPartitionLo = lo;
        cachedBaseRowStart = baseRowStart;
        cachedRowGroupIndex = rowGroupIndex;
        cachedRowGroupStartRow = lo - frameRowLo;
        remainingRowsInInterval = reenterPartitionHi - lo;
        return true;
    }

    @Override
    public void toPartition(int targetPartitionIndex) {
        partitionFrameCursor.toPartition(targetPartitionIndex);
        reenterPartitionFrame = false;
        reenterParquetDecoder = null;
        clearReenterPartitionFrameState();
        clearAddresses();
    }

    @Override
    public void toTop() {
        partitionFrameCursor.toTop();
        rampRowCount = 0;
        reenterPartitionFrame = false;
        reenterParquetDecoder = null;
        clearReenterPartitionFrameState();
        lowestOpenPartitionIndex = 0;
        remainingRowsInInterval = 0;
        cachedRowGroupIndex = 0;
        cachedBaseRowStart = 0;
        cachedRowGroupStartRow = 0;
        filterBufEnd = -1;
        clearAddresses();
    }

    /**
     * Populates column tops for a partition from column version metadata.
     * A column top value indicates the first row where the column has data;
     * rows before the top are NULL. Columns that don't exist in this
     * partition get top = partitionRowCount (all-null).
     */
    static void populateColumnTops(
            LongList columnTops,
            TableReader tableReader,
            ColumnVersionReader columnVersionReader,
            IntList columnIndexes,
            int columnCount,
            long partitionTimestamp,
            long partitionRowCount
    ) {
        // Use reader metadata (not factory metadata) for writer index lookup,
        // because factory metadata (e.g. SelectedRecordCursorFactory) may not
        // implement getWriterIndex().
        final RecordMetadata readerMetadata = tableReader.getMetadata();
        columnTops.clear();
        for (int i = 0; i < columnCount; i++) {
            final int readerColumnIndex = columnIndexes.getQuick(i);
            final int writerIndex = readerMetadata.getWriterIndex(readerColumnIndex);
            final int recordIndex = columnVersionReader.getRecordIndex(partitionTimestamp, writerIndex);
            if (recordIndex > -1) {
                columnTops.add(columnVersionReader.getColumnTopByIndex(recordIndex));
            } else if (columnVersionReader.getColumnTopPartitionTimestamp(writerIndex) <= partitionTimestamp) {
                columnTops.add(0); // column exists from start, no top
            } else {
                columnTops.add(partitionRowCount); // column doesn't exist - all-null
            }
        }
    }

    private long adjustNativeFrameHi(int base, long physicalLo, long physicalHi) {
        long adjustedHi = physicalHi;
        for (int i = 0; i < columnCount; i++) {
            final int columnIndex = columnIndexes.getQuick(i);
            final long top = reader.getColumnTop(base, columnIndex);
            if (top > physicalLo && top < adjustedHi) {
                adjustedHi = top;
            }
        }
        return adjustedHi;
    }

    private @Nullable TableReaderPageFrame computeNativeDeltaFrame(long partitionLo, long partitionHi) {
        final int base = reader.getColumnBase(reenterPartitionIndex);
        final int windowCount = PartitionFrameState.getWindowCount(reenterPartitionFrameState);
        long baseStartRow = cachedBaseRowStart;
        long windowStartRow = cachedRowGroupStartRow;
        for (int window = cachedRowGroupIndex; window < windowCount; window++) {
            final long baseRows = PartitionFrameState.getBaseRowCount(reenterPartitionFrameState, window);
            final long logicalRows = PartitionFrameState.getLogicalRowCount(reenterPartitionFrameState, window);
            final long windowEndRow = Math.addExact(windowStartRow, logicalRows);
            if (partitionLo < windowEndRow) {
                final long adjustedHi;
                final boolean requiresMaterialization = PartitionFrameState.requiresMaterialization(reenterPartitionFrameState, window);
                if (requiresMaterialization) {
                    if (preparedNativeBaseWindow != window) {
                        prepareNativePartitionFrameBaseColumns(base, window);
                    }
                    final long subframeSize = PartitionFrameState.getSubframeSize(reenterPartitionFrameState);
                    final long localLo = partitionLo - windowStartRow;
                    final long canonicalHi = Math.min(
                            logicalRows,
                            Math.multiplyExact(Math.floorDiv(localLo, subframeSize) + 1, subframeSize)
                    );
                    adjustedHi = Math.min(partitionHi, Math.addExact(windowStartRow, canonicalHi));
                } else {
                    preparedNativeBaseWindow = -1;
                    // nextSlow() gives every native partition a frame limit of one row or more
                    final long frameRowLimit = getNativeFrameRowLimit();
                    assert frameRowLimit > 0 : frameRowLimit;
                    final long frameLimit = Math.addExact(partitionLo, frameRowLimit);
                    final long requestedHi = Math.min(Math.min(partitionHi, windowEndRow), frameLimit);
                    final long physicalLo = Math.addExact(baseStartRow, partitionLo - windowStartRow);
                    final long requestedPhysicalHi = Math.addExact(physicalLo, requestedHi - partitionLo);
                    final long adjustedPhysicalHi = adjustNativeFrameHi(base, physicalLo, requestedPhysicalHi);
                    adjustedHi = Math.addExact(partitionLo, adjustedPhysicalHi - physicalLo);
                    fillNativeAddresses(base, physicalLo, adjustedPhysicalHi);
                }

                if (adjustedHi < partitionHi) {
                    reenterPartitionLo = adjustedHi;
                    reenterPartitionHi = partitionHi;
                    reenterPartitionFrame = true;
                } else {
                    reenterPartitionFrame = false;
                }
                if (adjustedHi >= windowEndRow) {
                    cachedBaseRowStart = Math.addExact(baseStartRow, baseRows);
                    cachedRowGroupIndex = window + 1;
                    cachedRowGroupStartRow = windowEndRow;
                } else {
                    cachedBaseRowStart = baseStartRow;
                    cachedRowGroupIndex = window;
                    cachedRowGroupStartRow = windowStartRow;
                }

                remainingRowsInInterval = partitionHi - adjustedHi;
                rampRowCount += adjustedHi - partitionLo;
                frame.pieceShift = 0;
                frame.skipSkeleton = false;
                frame.format = PartitionFormat.NATIVE;
                frame.parquetMetaDecoder = null;
                setFramePartitionFrameState(requiresMaterialization);
                frame.partitionHi = adjustedHi;
                frame.partitionIndex = reenterPartitionIndex;
                frame.partitionLo = partitionLo;
                frame.rowGroupIndex = window;
                setFrameRowBounds(
                        window,
                        partitionLo - windowStartRow,
                        adjustedHi - windowStartRow,
                        requiresMaterialization
                );
                return frame;
            }
            baseStartRow = Math.addExact(baseStartRow, baseRows);
            windowStartRow = windowEndRow;
        }
        reenterPartitionFrame = false;
        return null;
    }

    private TableReaderPageFrame computeNativeFrame(long partitionLo, long partitionHi, long skipTarget) {
        if (skipTarget > 0) {
            return computeNativeSkipFrame(partitionLo, partitionHi, skipTarget);
        }

        final int base = reader.getColumnBase(reenterPartitionIndex);

        // we may need to split this partition frame either along "top" lines, or along
        // max page frame sizes; to do this, we calculate min top value from given position
        long adjustedHi = Math.min(partitionHi, partitionLo + getNativeFrameRowLimit());

        // A COMPOSITE partition is several PIECES over one set of column files, and each piece sits at its own place in
        // those files.
        long pieceShift = 0;
        if (reader.getTxFile().isPartitionComposite(reenterPartitionIndex)) {
            final PartitionGeometry geometry = reader.getGeometry();
            final int piece = geometry.findPieceByRow(reenterPartitionIndex, partitionLo);
            pieceShift = geometry.getPieceShift(reenterPartitionIndex, piece);
            final long pieceHi = geometry.getPieceCumulativeLo(reenterPartitionIndex, piece)
                    + geometry.getPieceRowCount(reenterPartitionIndex, piece);
            if (pieceHi > partitionLo && pieceHi < adjustedHi) {
                adjustedHi = pieceHi;
            }
        }

        // Split along the column tops, which has to happen AFTER the piece is known: a top is a FILE row and
        // partitionLo/adjustedHi are PARTITION rows, so the two are only comparable once the piece's shift is in hand.
        for (int i = 0; i < columnCount; i++) {
            final int columnIndex = columnIndexes.getQuick(i);
            final long top = reader.getColumnTop(base, columnIndex) - pieceShift;
            if (top > partitionLo && top < adjustedHi) {
                adjustedHi = top;
            }
        }

        fillNativeAddresses(base, partitionLo + pieceShift, adjustedHi + pieceShift);

        // it is possible that all columns in partition frame are empty, but it doesn't mean
        // the partition frame size is 0; sometimes we may want to imply nulls
        if (adjustedHi < partitionHi) {
            reenterPartitionLo = adjustedHi;
            reenterPartitionHi = partitionHi;
            reenterPartitionFrame = true;
        } else {
            reenterPartitionFrame = false;
        }

        // remaining rows in the partition = size of the partition - max row number of the frame
        remainingRowsInInterval = partitionHi - adjustedHi;
        rampRowCount += adjustedHi - partitionLo;

        frame.partitionLo = partitionLo;
        frame.partitionHi = adjustedHi;
        frame.pieceShift = pieceShift;
        frame.skipSkeleton = false;
        frame.partitionFrameState = 0;
        frame.format = PartitionFormat.NATIVE;
        frame.parquetMetaDecoder = null;
        frame.rowGroupIndex = -1;
        frame.rowGroupLo = -1;
        frame.rowGroupHi = -1;
        frame.partitionFrameRowLo = -1;
        frame.partitionFrameRowHi = -1;
        frame.partitionIndex = reenterPartitionIndex;
        return frame;
    }

    private TableReaderPageFrame computeNativeSkipFrame(long partitionLo, long partitionHi, long skipTarget) {
        final long skipHi = skipTarget >= partitionHi - partitionLo ? partitionHi : partitionLo + skipTarget;
        // Publish no addresses at all rather than the previous frame's: a skip-only frame still reaches
        // PageFrameAddressCache, and a stale-but-plausible address there would read the wrong rows if anything
        // ever navigated to it, whereas a zero address cannot be mistaken for a live one.
        clearAddresses();

        if (skipHi < partitionHi) {
            reenterPartitionLo = skipHi;
            reenterPartitionHi = partitionHi;
            reenterPartitionFrame = true;
        } else {
            reenterPartitionFrame = false;
        }
        remainingRowsInInterval = partitionHi - skipHi;

        frame.partitionLo = partitionLo;
        frame.partitionHi = skipHi;
        // A skeleton may span several pieces, so no single shift describes it. Nothing reads a shift off a frame
        // the caller discards, and 0 is what the whole-partition skeleton in next(long) publishes.
        frame.pieceShift = 0;
        frame.skipSkeleton = true;
        frame.partitionFrameState = 0;
        frame.format = PartitionFormat.NATIVE;
        frame.parquetMetaDecoder = null;
        frame.rowGroupIndex = -1;
        frame.rowGroupLo = -1;
        frame.rowGroupHi = -1;
        frame.partitionFrameRowLo = -1;
        frame.partitionFrameRowHi = -1;
        frame.partitionIndex = reenterPartitionIndex;
        return frame;
    }

    private @Nullable TableReaderPageFrame computeParquetFrame(long partitionLo, long partitionHi) {
        final ParquetMetaFileReader metadata = reenterParquetDecoder.metadata();
        final int rowGroupCount = reenterPartitionFrameState == 0
                ? metadata.getRowGroupCount()
                : PartitionFrameState.getWindowCount(reenterPartitionFrameState);

        if (reenterPartitionFrameState == 0 && partitionHi > metadata.getPartitionRowCount()) {
            throw CairoException.critical(0)
                    .put("parquet partition row count mismatch [partitionHi=").put(partitionHi)
                    .put(", parquetRowCount=").put(metadata.getPartitionRowCount())
                    .put(", partitionIndex=").put(reenterPartitionIndex)
                    .put(']');
        }

        final int parquetRowGroupCount = metadata.getRowGroupCount();
        long rowGroupStartRow = cachedRowGroupStartRow;
        for (int i = cachedRowGroupIndex; i < rowGroupCount; i++) {
            final long rowGroupSize = reenterPartitionFrameState == 0
                    ? metadata.getRowGroupSize(i)
                    : PartitionFrameState.getLogicalRowCount(reenterPartitionFrameState, i);
            final long rowGroupEndRow = rowGroupStartRow + rowGroupSize;

            if (partitionLo < rowGroupEndRow) {
                if ((reenterPartitionFrameState == 0 || !PartitionFrameState.requiresMaterialization(reenterPartitionFrameState, i))
                        && i < parquetRowGroupCount
                        && filterBufEnd != -1 && ParquetRowGroupFilter.canSkipRowGroup(
                        i,
                        metadata,
                        filterList,
                        filterBufEnd
                )) {
                    partitionLo = rowGroupEndRow;
                    if (partitionLo >= partitionHi) {
                        reenterPartitionFrame = false;
                        return null;
                    }
                    rowGroupStartRow = rowGroupEndRow;
                    continue;
                }

                final boolean requiresMaterialization = reenterPartitionFrameState != 0
                        && PartitionFrameState.requiresMaterialization(reenterPartitionFrameState, i);
                final long adjustedHi;
                if (requiresMaterialization) {
                    final long subframeSize = PartitionFrameState.getSubframeSize(reenterPartitionFrameState);
                    final long localLo = partitionLo - rowGroupStartRow;
                    final long canonicalHi = Math.min(
                            rowGroupSize,
                            Math.multiplyExact(Math.floorDiv(localLo, subframeSize) + 1, subframeSize)
                    );
                    adjustedHi = Math.min(partitionHi, Math.addExact(rowGroupStartRow, canonicalHi));
                } else {
                    long rowLimit = reenterPageFrameRowLimit;
                    if (isParquetPrefixCapped && rampFirstFrameRowCount > 0 && rampRowCount < rampFirstFrameRowCount) {
                        final long localBudget = rampFirstFrameRowCount - rampRowCount;
                        final long availableRows = Math.min(partitionHi, rowGroupEndRow) - partitionLo;
                        if (availableRows > localBudget * 2L) {
                            rowLimit = rowLimit > 0 ? Math.min(rowLimit, localBudget) : localBudget;
                        }
                    }
                    final long frameLimitedHi = rowLimit > 0
                            ? partitionLo + rowLimit
                            : Long.MAX_VALUE;
                    adjustedHi = Math.min(Math.min(partitionHi, rowGroupEndRow), frameLimitedHi);
                }
                if (adjustedHi < partitionHi) {
                    reenterPartitionLo = adjustedHi;
                    reenterPartitionHi = partitionHi;
                    reenterPartitionFrame = true;
                } else {
                    reenterPartitionFrame = false;
                }

                // Advance to the next row group only when this one is exhausted; a cut inside the
                // row group re-enters the same group on the next call.
                if (adjustedHi >= rowGroupEndRow) {
                    cachedRowGroupIndex = i + 1;
                    cachedRowGroupStartRow = rowGroupEndRow;
                } else {
                    cachedRowGroupIndex = i;
                    cachedRowGroupStartRow = rowGroupStartRow;
                }

                remainingRowsInInterval = partitionHi - adjustedHi;
                rampRowCount += adjustedHi - partitionLo;

                frame.parquetMetaDecoder = reenterParquetDecoder;
                setFramePartitionFrameState(requiresMaterialization);
                frame.partitionLo = partitionLo;
                frame.partitionHi = adjustedHi;
                // Symbol indexes store index rows, see ParquetMetaFileReader#getRowGroupIndexRowLo.
                frame.pieceShift = i < parquetRowGroupCount
                        ? metadata.getRowGroupIndexRowLo(i, rowGroupStartRow) - rowGroupStartRow
                        : 0;
                frame.skipSkeleton = false;
                frame.format = PartitionFormat.PARQUET;
                frame.rowGroupIndex = i;
                setFrameRowBounds(
                        i,
                        partitionLo - rowGroupStartRow,
                        adjustedHi - rowGroupStartRow,
                        requiresMaterialization
                );
                frame.partitionIndex = reenterPartitionIndex;
                return frame;
            }
            rowGroupStartRow = rowGroupEndRow;
        }

        // partitionLo is beyond all row groups
        reenterPartitionFrame = false;
        return null;
    }

    private @Nullable TableReaderPageFrame nextSlow(PartitionFrame partitionFrame, long lo, long hi, long skipTarget) {
        final byte format = partitionFrame.getPartitionFormat();
        if (format == PartitionFormat.PARQUET) {
            clearAddresses();
            reenterParquetDecoder = partitionFrame.getParquetMetaDecoder();
            setReenterPartitionFrameState(partitionFrame);
            reenterPartitionFormat = PartitionFormat.PARQUET;
            // A row group stays one frame: sub-frames would each decompress its shared parquet pages
            // again. Only a row group above the 24-bit batched GROUP BY row index splits.
            reenterPageFrameRowLimit = Map.BATCH_ROW_INDEX_MASK + 1;
            cachedRowGroupIndex = 0;
            cachedRowGroupStartRow = 0;
            assert reenterParquetDecoder != null;
            prepareParquetFilterList();
            return computeParquetFrame(lo, hi);
        }

        assert format == PartitionFormat.NATIVE;
        reenterParquetDecoder = null;
        setReenterPartitionFrameState(partitionFrame);
        reenterPartitionFormat = PartitionFormat.NATIVE;
        reenterPageFrameRowLimit = NativeFrameBoundaries.calculatePageFrameRowLimit(lo, hi, pageFrameMinRows, pageFrameMaxRows, sharedQueryWorkerCount);
        if (reenterPartitionFrameState != 0) {
            cachedBaseRowStart = 0;
            cachedRowGroupIndex = 0;
            cachedRowGroupStartRow = 0;
            clearAddresses();
            return computeNativeDeltaFrame(lo, hi);
        }
        clearReenterPartitionFrameState();
        return computeNativeFrame(lo, hi, skipTarget);
    }
}
