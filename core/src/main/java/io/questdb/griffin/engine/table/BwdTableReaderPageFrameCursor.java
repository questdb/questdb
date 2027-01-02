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
import io.questdb.cairo.ParquetMetaFileReader;
import io.questdb.cairo.PartitionGeometry;
import io.questdb.cairo.map.Map;
import io.questdb.cairo.sql.PageFrame;
import io.questdb.cairo.sql.PageFrameAddressCache;
import io.questdb.cairo.sql.PartitionFormat;
import io.questdb.cairo.sql.PartitionFrame;
import io.questdb.cairo.sql.PartitionFrameState;
import io.questdb.std.IntList;
import io.questdb.std.ObjList;
import io.questdb.std.Rows;
import org.jetbrains.annotations.Nullable;

public class BwdTableReaderPageFrameCursor extends AbstractTableReaderPageFrameCursor {
    // Track the highest partition index that has not been released yet
    private int highestOpenPartitionIndex = -1;

    public BwdTableReaderPageFrameCursor(
            IntList columnIndexes,
            IntList columnSizeShifts,
            @Nullable ObjList<PushdownFilterCondition> pushdownFilterConditions,
            int sharedQueryWorkerCount
    ) {
        super(columnIndexes, columnSizeShifts, pushdownFilterConditions, sharedQueryWorkerCount);
        cachedRowGroupIndex = -1;
        cachedBaseRowStart = -1;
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
                    // all remaining row groups in this partition were skipped, try next partition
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
                // Track highest partition index seen (for backward cursor, first partition seen has highest index)
                if (highestOpenPartitionIndex < 0) {
                    highestOpenPartitionIndex = reenterPartitionIndex;
                }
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
                // all row groups in this parquet partition were skipped, try next partition
                continue;
            }
            return null;
        }
    }

    @Override
    public void releaseOpenPartitions() {
        // Guard against being called before next() or after toTop() when no partitions are open.
        // highestOpenPartitionIndex is -1 until the first partition is opened by next().
        if (highestOpenPartitionIndex < 0 || highestOpenPartitionIndex <= reenterPartitionIndex) {
            return;
        }
        // Close all partitions from highestOpenPartitionIndex down to (but not including) current partition
        // Backward cursor scans from high to low partition indices
        for (int i = highestOpenPartitionIndex; i > reenterPartitionIndex; i--) {
            reader.closePartitionByIndex(i);
        }
        highestOpenPartitionIndex = reenterPartitionIndex;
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
        if (rowGroupIndex < 0
                || (cachedRowGroupIndex >= 0 && rowGroupIndex > cachedRowGroupIndex)
                || frameRowLo < 0
                || frameRowHi - frameRowLo != frameSize
                || lo < frameRowLo) {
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
                if (cachedRowGroupIndex >= 0 && baseRowStart >= 0) {
                    for (int w = cachedRowGroupIndex - 1; w >= rowGroupIndex; w--) {
                        baseRowStart -= PartitionFrameState.getBaseRowCount(reenterPartitionFrameState, w);
                    }
                } else {
                    baseRowStart = -1;
                }
            }
        } else {
            final ParquetMetaFileReader metadata = reenterParquetDecoder.metadata();
            if (rowGroupIndex >= metadata.getRowGroupCount() || frameRowHi > metadata.getRowGroupSize(rowGroupIndex)) {
                return false;
            }
        }
        reenterPartitionHi = hi;
        cachedBaseRowStart = baseRowStart;
        cachedRowGroupIndex = rowGroupIndex;
        cachedRowGroupStartRow = lo - frameRowLo;
        remainingRowsInInterval = hi - reenterPartitionLo;
        return true;
    }

    @Override
    public void toTop() {
        partitionFrameCursor.toTop();
        rampRowCount = 0;
        reenterPartitionFrame = false;
        reenterParquetDecoder = null;
        clearReenterPartitionFrameState();
        highestOpenPartitionIndex = -1;
        remainingRowsInInterval = 0;
        cachedRowGroupIndex = -1;
        cachedBaseRowStart = -1;
        cachedRowGroupStartRow = 0;
        filterBufEnd = -1;
        clearAddresses();
    }

    private long adjustNativeFrameLo(int base, long physicalLo, long physicalHi) {
        long adjustedLo = physicalLo;
        for (int i = 0; i < columnCount; i++) {
            final int columnIndex = columnIndexes.getQuick(i);
            final long top = reader.getColumnTop(base, columnIndex);
            if (top > adjustedLo && top < physicalHi) {
                adjustedLo = top;
            }
        }
        return adjustedLo;
    }

    private @Nullable TableReaderPageFrame computeNativeDeltaFrame(long partitionLo, long partitionHi) {
        final int base = reader.getColumnBase(reenterPartitionIndex);
        final int windowCount = PartitionFrameState.getWindowCount(reenterPartitionFrameState);
        int targetWindow = -1;
        long baseStartRow = 0;
        long windowStartRow = 0;
        if (cachedRowGroupIndex >= 0 && cachedRowGroupIndex < windowCount && cachedBaseRowStart >= 0) {
            final long cachedLogicalRows = PartitionFrameState.getLogicalRowCount(reenterPartitionFrameState, cachedRowGroupIndex);
            final long cachedWindowEnd = Math.addExact(cachedRowGroupStartRow, cachedLogicalRows);
            if (partitionHi > cachedRowGroupStartRow && partitionHi <= cachedWindowEnd) {
                targetWindow = cachedRowGroupIndex;
                windowStartRow = cachedRowGroupStartRow;
                baseStartRow = cachedBaseRowStart;
            } else if (partitionHi <= cachedRowGroupStartRow) {
                long curWindowEnd = cachedRowGroupStartRow;
                long curBaseEnd = cachedBaseRowStart;
                for (int window = cachedRowGroupIndex - 1; window >= 0; window--) {
                    final long logicalRows = PartitionFrameState.getLogicalRowCount(reenterPartitionFrameState, window);
                    final long baseRows = PartitionFrameState.getBaseRowCount(reenterPartitionFrameState, window);
                    final long curWindowStart = curWindowEnd - logicalRows;
                    final long curBaseStart = curBaseEnd - baseRows;
                    if (partitionHi > curWindowStart) {
                        targetWindow = window;
                        windowStartRow = curWindowStart;
                        baseStartRow = curBaseStart;
                        break;
                    }
                    curWindowEnd = curWindowStart;
                    curBaseEnd = curBaseStart;
                }
            }
        }

        if (targetWindow < 0) {
            long curBaseStart = 0;
            long curWindowStart = 0;
            for (int window = 0; window < windowCount; window++) {
                final long baseRows = PartitionFrameState.getBaseRowCount(reenterPartitionFrameState, window);
                final long logicalRows = PartitionFrameState.getLogicalRowCount(reenterPartitionFrameState, window);
                final long curWindowEnd = Math.addExact(curWindowStart, logicalRows);
                if (partitionHi > curWindowStart && partitionHi <= curWindowEnd) {
                    targetWindow = window;
                    windowStartRow = curWindowStart;
                    baseStartRow = curBaseStart;
                    break;
                }
                curBaseStart = Math.addExact(curBaseStart, baseRows);
                curWindowStart = curWindowEnd;
            }
        }

        if (targetWindow < 0) {
            reenterPartitionFrame = false;
            return null;
        }

        final long adjustedLo;
        final boolean requiresMaterialization = PartitionFrameState.requiresMaterialization(reenterPartitionFrameState, targetWindow);
        if (requiresMaterialization) {
            if (preparedNativeBaseWindow != targetWindow) {
                prepareNativePartitionFrameBaseColumns(base, targetWindow);
            }
            final long subframeSize = PartitionFrameState.getSubframeSize(reenterPartitionFrameState);
            final long localHi = partitionHi - windowStartRow;
            final long canonicalLo = Math.multiplyExact(
                    Math.floorDiv(localHi - 1, subframeSize),
                    subframeSize
            );
            adjustedLo = Math.max(partitionLo, Math.addExact(windowStartRow, canonicalLo));
        } else {
            preparedNativeBaseWindow = -1;
            // nextSlow() gives every native partition a frame limit of one row or more
            final long frameRowLimit = getNativeFrameRowLimit();
            assert frameRowLimit > 0 : frameRowLimit;
            final long frameLimit = partitionHi - frameRowLimit;
            final long requestedLo = Math.max(Math.max(partitionLo, windowStartRow), frameLimit);
            final long physicalHi = Math.addExact(baseStartRow, partitionHi - windowStartRow);
            final long requestedPhysicalLo = physicalHi - (partitionHi - requestedLo);
            final long adjustedPhysicalLo = adjustNativeFrameLo(base, requestedPhysicalLo, physicalHi);
            adjustedLo = partitionHi - (physicalHi - adjustedPhysicalLo);
            fillNativeAddresses(base, adjustedPhysicalLo, physicalHi);
        }

        if (adjustedLo > partitionLo) {
            reenterPartitionLo = partitionLo;
            reenterPartitionHi = adjustedLo;
            reenterPartitionFrame = true;
        } else {
            reenterPartitionFrame = false;
        }

        remainingRowsInInterval = adjustedLo - partitionLo;
        rampRowCount += partitionHi - adjustedLo;
        frame.pieceShift = 0;
        frame.skipSkeleton = false;
        frame.format = PartitionFormat.NATIVE;
        frame.parquetMetaDecoder = null;
        setFramePartitionFrameState(requiresMaterialization);
        frame.partitionHi = partitionHi;
        frame.partitionIndex = reenterPartitionIndex;
        frame.partitionLo = adjustedLo;
        frame.rowGroupIndex = targetWindow;
        cachedRowGroupIndex = targetWindow;
        cachedRowGroupStartRow = windowStartRow;
        cachedBaseRowStart = baseStartRow;
        setFrameRowBounds(
                targetWindow,
                adjustedLo - windowStartRow,
                partitionHi - windowStartRow,
                requiresMaterialization
        );
        return frame;
    }

    private TableReaderPageFrame computeNativeFrame(long partitionLo, long partitionHi, long skipTarget) {
        if (skipTarget > 0) {
            return computeNativeSkipFrame(partitionLo, partitionHi, skipTarget);
        }

        final int base = reader.getColumnBase(reenterPartitionIndex);

        // we may need to split this partition frame either along "top" lines, or along
        // max page frame sizes; to do this, we calculate min top value from given position
        long adjustedLo = Math.max(partitionLo, partitionHi - getNativeFrameRowLimit());

        // A COMPOSITE partition is several PIECES over one set of column files, each sitting at its own place in them,
        // so a frame is cut at piece boundaries and carries that piece's SHIFT - the term that turns a partition row.
        long pieceShift = 0;
        if (reader.getTxFile().isPartitionComposite(reenterPartitionIndex)) {
            final PartitionGeometry geometry = reader.getGeometry();
            final int piece = geometry.findPieceByRow(reenterPartitionIndex, partitionHi - 1);
            pieceShift = geometry.getPieceShift(reenterPartitionIndex, piece);
            final long pieceLo = geometry.getPieceCumulativeLo(reenterPartitionIndex, piece);
            if (pieceLo > adjustedLo && pieceLo < partitionHi) {
                adjustedLo = pieceLo;
            }
        }

        // Split along the column tops, which has to happen AFTER the piece is known: a top is a FILE row and
        // adjustedLo/partitionHi are PARTITION rows, so the two are only comparable once the piece's shift is in hand.
        for (int i = 0; i < columnCount; i++) {
            final int columnIndex = columnIndexes.getQuick(i);
            final long top = reader.getColumnTop(base, columnIndex) - pieceShift;
            if (top > adjustedLo && top < partitionHi) {
                adjustedLo = top;
            }
        }

        fillNativeAddresses(base, adjustedLo + pieceShift, partitionHi + pieceShift);

        // it is possible that all columns in partition frame are empty, but it doesn't mean
        // the partition frame size is 0; sometimes we may want to imply nulls
        if (partitionLo < adjustedLo) {
            this.reenterPartitionLo = partitionLo;
            this.reenterPartitionHi = adjustedLo;
            this.reenterPartitionFrame = true;
        } else {
            this.reenterPartitionFrame = false;
        }

        // remaining rows in the partition = max row number in the frame - min row number of the partition
        remainingRowsInInterval = adjustedLo - partitionLo;
        rampRowCount += partitionHi - adjustedLo;

        frame.partitionLo = adjustedLo;
        frame.partitionHi = partitionHi;
        frame.pieceShift = pieceShift;
        frame.skipSkeleton = false;
        frame.partitionFrameState = 0;
        frame.parquetMetaDecoder = null;
        frame.format = PartitionFormat.NATIVE;
        frame.rowGroupIndex = -1;
        frame.rowGroupLo = -1;
        frame.rowGroupHi = -1;
        frame.partitionFrameRowLo = -1;
        frame.partitionFrameRowHi = -1;
        frame.partitionIndex = reenterPartitionIndex;
        return frame;
    }

    private TableReaderPageFrame computeNativeSkipFrame(long partitionLo, long partitionHi, long skipTarget) {
        final long skipLo = skipTarget >= partitionHi - partitionLo ? partitionLo : partitionHi - skipTarget;
        // Publish no addresses at all rather than the previous frame's: a skip-only frame still reaches
        // PageFrameAddressCache, and a stale-but-plausible address there would read the wrong rows if anything
        // ever navigated to it, whereas a zero address cannot be mistaken for a live one.
        clearAddresses();

        if (partitionLo < skipLo) {
            this.reenterPartitionLo = partitionLo;
            this.reenterPartitionHi = skipLo;
            this.reenterPartitionFrame = true;
        } else {
            this.reenterPartitionFrame = false;
        }
        remainingRowsInInterval = skipLo - partitionLo;

        frame.partitionLo = skipLo;
        frame.partitionHi = partitionHi;
        // A skeleton may span several pieces, so no single shift describes it. Nothing reads a shift off a frame
        // the caller discards, and 0 is what the whole-partition skeleton in next(long) publishes.
        frame.pieceShift = 0;
        frame.skipSkeleton = true;
        frame.partitionFrameState = 0;
        frame.parquetMetaDecoder = null;
        frame.format = PartitionFormat.NATIVE;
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
        int targetGroup = -1;
        long targetGroupStart = 0;

        // Use cached position if available
        if (cachedRowGroupIndex >= 0 && cachedRowGroupIndex < rowGroupCount) {
            final long cachedGroupSize = reenterPartitionFrameState == 0
                    ? metadata.getRowGroupSize(cachedRowGroupIndex)
                    : PartitionFrameState.getLogicalRowCount(reenterPartitionFrameState, cachedRowGroupIndex);
            final long cachedGroupEndRow = cachedRowGroupStartRow + cachedGroupSize;
            if (partitionHi > cachedRowGroupStartRow && partitionHi <= cachedGroupEndRow) {
                // partitionHi is within the cached row group, use it directly
                targetGroup = cachedRowGroupIndex;
                targetGroupStart = cachedRowGroupStartRow;
            } else if (partitionHi <= cachedRowGroupStartRow) {
                // partitionHi moved to earlier row groups, search backward from cache
                long rowGroupEndRow = cachedRowGroupStartRow;
                for (int i = cachedRowGroupIndex - 1; i >= 0; i--) {
                    final long rowGroupSize = reenterPartitionFrameState == 0
                            ? metadata.getRowGroupSize(i)
                            : PartitionFrameState.getLogicalRowCount(reenterPartitionFrameState, i);
                    final long rowGroupStartRow = rowGroupEndRow - rowGroupSize;
                    if (partitionHi > rowGroupStartRow) {
                        targetGroup = i;
                        targetGroupStart = rowGroupStartRow;
                        cachedRowGroupIndex = i;
                        cachedRowGroupStartRow = rowGroupStartRow;
                        break;
                    }
                    rowGroupEndRow = rowGroupStartRow;
                }
            }
        }

        // fallback
        if (targetGroup < 0) {
            long rowGroupStartRow = 0;
            for (int i = 0; i < rowGroupCount; i++) {
                final long rowGroupSize = reenterPartitionFrameState == 0
                        ? metadata.getRowGroupSize(i)
                        : PartitionFrameState.getLogicalRowCount(reenterPartitionFrameState, i);
                final long rowGroupEndRow = rowGroupStartRow + rowGroupSize;
                if (partitionHi <= rowGroupEndRow) {
                    targetGroup = i;
                    targetGroupStart = rowGroupStartRow;
                    cachedRowGroupIndex = i;
                    cachedRowGroupStartRow = rowGroupStartRow;
                    break;
                }
                rowGroupStartRow = rowGroupEndRow;
            }
        }

        if (targetGroup < 0) {
            this.reenterPartitionFrame = false;
            return null;
        }

        while (targetGroup >= 0) {
            if ((reenterPartitionFrameState == 0 || !PartitionFrameState.requiresMaterialization(reenterPartitionFrameState, targetGroup))
                    && targetGroup < parquetRowGroupCount
                    && filterBufEnd != -1 && ParquetRowGroupFilter.canSkipRowGroup(
                    targetGroup,
                    metadata,
                    filterList,
                    filterBufEnd
            )) {
                partitionHi = targetGroupStart;
                if (partitionHi <= partitionLo) {
                    this.reenterPartitionFrame = false;
                    return null;
                }
                targetGroup--;
                if (targetGroup >= 0) {
                    targetGroupStart -= reenterPartitionFrameState == 0
                            ? metadata.getRowGroupSize(targetGroup)
                            : PartitionFrameState.getLogicalRowCount(reenterPartitionFrameState, targetGroup);
                }
                continue;
            }

            final boolean requiresMaterialization = reenterPartitionFrameState != 0
                    && PartitionFrameState.requiresMaterialization(reenterPartitionFrameState, targetGroup);
            final long adjustedLo;
            if (requiresMaterialization) {
                final long subframeSize = PartitionFrameState.getSubframeSize(reenterPartitionFrameState);
                final long localHi = partitionHi - targetGroupStart;
                final long canonicalLo = Math.multiplyExact(
                        Math.floorDiv(localHi - 1, subframeSize),
                        subframeSize
                );
                adjustedLo = Math.max(partitionLo, Math.addExact(targetGroupStart, canonicalLo));
            } else {
                long rowLimit = reenterPageFrameRowLimit;
                if (isParquetPrefixCapped && rampFirstFrameRowCount > 0 && rampRowCount < rampFirstFrameRowCount) {
                    final long localBudget = rampFirstFrameRowCount - rampRowCount;
                    final long availableRows = partitionHi - Math.max(partitionLo, targetGroupStart);
                    if (availableRows > localBudget * 2L) {
                        rowLimit = rowLimit > 0 ? Math.min(rowLimit, localBudget) : localBudget;
                    }
                }
                final long frameLimitedLo = rowLimit > 0
                        ? partitionHi - rowLimit
                        : Long.MIN_VALUE;
                adjustedLo = Math.max(Math.max(partitionLo, targetGroupStart), frameLimitedLo);
            }
            if (adjustedLo > partitionLo) {
                this.reenterPartitionLo = partitionLo;
                this.reenterPartitionHi = adjustedLo;
                this.reenterPartitionFrame = true;
            } else {
                this.reenterPartitionFrame = false;
            }

            remainingRowsInInterval = adjustedLo - partitionLo;
            rampRowCount += partitionHi - adjustedLo;

            frame.partitionLo = adjustedLo;
            frame.partitionHi = partitionHi;
            // Symbol indexes store index rows, see ParquetMetaFileReader#getRowGroupIndexRowLo.
            frame.pieceShift = targetGroup < parquetRowGroupCount
                    ? metadata.getRowGroupIndexRowLo(targetGroup, targetGroupStart) - targetGroupStart
                    : 0;
            frame.skipSkeleton = false;
            frame.format = PartitionFormat.PARQUET;
            setFramePartitionFrameState(requiresMaterialization);
            frame.parquetMetaDecoder = reenterParquetDecoder;
            frame.rowGroupIndex = targetGroup;
            setFrameRowBounds(
                    targetGroup,
                    adjustedLo - targetGroupStart,
                    partitionHi - targetGroupStart,
                    requiresMaterialization
            );
            frame.partitionIndex = reenterPartitionIndex;
            // Update cache to avoid re-scanning skipped row groups on next call
            cachedRowGroupIndex = targetGroup;
            cachedRowGroupStartRow = targetGroupStart;
            return frame;
        }

        // All row groups were skipped
        this.reenterPartitionFrame = false;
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
            cachedRowGroupIndex = -1;
            cachedBaseRowStart = -1;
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
            cachedRowGroupIndex = -1;
            cachedBaseRowStart = -1;
            cachedRowGroupStartRow = 0;
            clearAddresses();
            return computeNativeDeltaFrame(lo, hi);
        }
        clearReenterPartitionFrameState();
        return computeNativeFrame(lo, hi, skipTarget);
    }
}
