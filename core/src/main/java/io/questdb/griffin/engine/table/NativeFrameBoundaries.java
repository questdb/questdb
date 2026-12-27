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

import io.questdb.cairo.ColumnVersionReader;
import io.questdb.cairo.PartitionGeometry;
import io.questdb.cairo.TableReader;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.std.IntList;
import io.questdb.std.LongList;
import org.jetbrains.annotations.Nullable;

/**
 * Where a native partition's page frames begin and end.
 */
final class NativeFrameBoundaries {
    // Caps the worker divisor during frame ramp-up so high-core servers (W > 16) do not emit
    // hundreds of tiny frames while keeping Wave 1 bounded (<= ~44K rows at dispatch.limit=32).
    static final int MAX_RAMP_WORKER_DIVISOR = 16;
    private final LongList columnTops = new LongList();
    // Exclusive high row of each frame, in order. A frame's low row is the previous entry, or 0.
    private final LongList frameHis = new LongList();

    static long calculatePageFrameRowLimit(
            long partitionLo,
            long partitionHi,
            long pageFrameMinRows,
            long pageFrameMaxRows,
            int sharedQueryWorkerCount
    ) {
        final int workerCount = Math.max(sharedQueryWorkerCount, 1);
        long rowsPerFrame = Math.min(pageFrameMaxRows, Math.max(pageFrameMinRows, (partitionHi - partitionLo) / workerCount));
        final long lastFrameSize = (partitionHi - partitionLo) % rowsPerFrame;
        if (lastFrameSize > 0 && lastFrameSize < pageFrameMinRows) {
            // Adjust the limit, so that we don't have tiny trailing frames.
            final long frameCount = Math.max((partitionHi - partitionLo) / rowsPerFrame, 1);
            rowsPerFrame += (lastFrameSize + frameCount - 1) / frameCount;
        }
        // Tail balancing must respect the cap: batched GROUP BY packs frame-relative row indexes.
        return Math.min(pageFrameMaxRows, rowsPerFrame);
    }

    /**
     * Variant of {@link #calculatePageFrameRowLimit(long, long, long, long, int)} that honors a
     * consumer's row cap; see {@link io.questdb.cairo.sql.PageFrameCursor#capPageFrameRows(long)}.
     * A cap below the maximum replaces the maximum and also bounds the minimum, and no frame grows
     * past the cap to absorb a short last frame. A cap at or above the maximum has no effect.
     */
    static long calculatePageFrameRowLimit(
            long partitionLo,
            long partitionHi,
            long pageFrameMinRows,
            long pageFrameMaxRows,
            int sharedQueryWorkerCount,
            long pageFrameRowCap
    ) {
        if (pageFrameRowCap >= pageFrameMaxRows) {
            return calculatePageFrameRowLimit(partitionLo, partitionHi, pageFrameMinRows, pageFrameMaxRows, sharedQueryWorkerCount);
        }
        assert pageFrameRowCap > 0;
        return Math.min(
                pageFrameRowCap,
                calculatePageFrameRowLimit(partitionLo, partitionHi, Math.min(pageFrameMinRows, pageFrameRowCap), pageFrameRowCap, sharedQueryWorkerCount)
        );
    }

    public long getQuick(int index) {
        return frameHis.getQuick(index);
    }

    public void of(
            TableReader tableReader,
            ColumnVersionReader columnVersionReader,
            IntList columnIndexes,
            int columnCount,
            int partitionIndex,
            long partitionTimestamp,
            long partitionRowCount,
            int pageFrameMinRows,
            int pageFrameMaxRows,
            int workerCount
    ) {
        // Resolving the geometry costs a read, so only a composite partition pays for it.
        final PartitionGeometry geometry = tableReader.getTxFile().isPartitionComposite(partitionIndex)
                ? tableReader.getGeometry()
                : null;
        // A column absent from this partition has no top of its own, so both this prediction and the open path
        // (TableReader.reloadColumnAt) invent one, and they have to invent the SAME one: the partition's mapped
        // extent, which is what the open path stores. A top is a FILE row, and frameHi() compares it against
        // partition rows by subtracting the piece shift - so the live row count, which is short of the extent by
        // every dead row, would cut a frame the opened partition does not have.
        final long absentColumnTop = geometry != null ? geometry.getLiveFileExtent(partitionIndex) : partitionRowCount;
        populateColumnTops(tableReader, columnVersionReader, columnIndexes, columnCount, partitionTimestamp, absentColumnTop);

        final long pageFrameRowLimit = calculatePageFrameRowLimit(
                0,
                partitionRowCount,
                pageFrameMinRows,
                pageFrameMaxRows,
                workerCount
        );

        frameHis.clear();
        long lo = 0;
        while (lo < partitionRowCount) {
            final long hi = frameHi(
                    geometry,
                    columnCount,
                    partitionIndex,
                    lo,
                    Math.min(partitionRowCount, lo + pageFrameRowLimit)
            );
            frameHis.add(hi);
            lo = hi;
        }
    }

    public int size() {
        return frameHis.size();
    }

    /**
     * Exclusive high row of the frame starting at {@code lo}, cut first at a composite piece
     * boundary and then at a column top. {@code hiLimit} is the high row before either cut.
     */
    private long frameHi(
            @Nullable PartitionGeometry geometry,
            int columnCount,
            int partitionIndex,
            long lo,
            long hiLimit
    ) {
        long adjustedHi = hiLimit;
        long pieceShift = 0;
        // A COMPOSITE partition is several PIECES over one set of column files, and each piece sits at its own place in
        // those files.
        if (geometry != null) {
            final int piece = geometry.findPieceByRow(partitionIndex, lo);
            pieceShift = geometry.getPieceShift(partitionIndex, piece);
            final long pieceHi = geometry.getPieceCumulativeLo(partitionIndex, piece)
                    + geometry.getPieceRowCount(partitionIndex, piece);
            if (pieceHi > lo && pieceHi < adjustedHi) {
                adjustedHi = pieceHi;
            }
        }
        // The column top cut has to come AFTER the piece is known: a top is a FILE row while lo and adjustedHi are
        // PARTITION rows, and the two are only comparable once the shift is in hand.
        for (int i = 0; i < columnCount; i++) {
            final long top = columnTops.getQuick(i) - pieceShift;
            if (top > lo && top < adjustedHi) {
                adjustedHi = top;
            }
        }
        return adjustedHi;
    }

    /**
     * Reads each column's top - the first row where it has data, with the rows before it NULL - from column version
     * metadata. {@code absentColumnTop} is the top to invent for a column the partition does not hold at all; it has
     * to be the one the open path invents, see {@link #of}. A column the frame cursor pads without a reader column,
     * mapped to a negative index, has no top: no frame of the open path ends at it.
     */
    private void populateColumnTops(
            TableReader tableReader,
            ColumnVersionReader columnVersionReader,
            IntList columnIndexes,
            int columnCount,
            long partitionTimestamp,
            long absentColumnTop
    ) {
        // Reader metadata, not factory metadata, for the writer index lookup: factory metadata (a
        // SelectedRecordCursorFactory's, say) may not implement getWriterIndex().
        final RecordMetadata readerMetadata = tableReader.getMetadata();
        columnTops.clear();
        for (int i = 0; i < columnCount; i++) {
            final int readerColumnIndex = columnIndexes.getQuick(i);
            if (readerColumnIndex < 0) {
                columnTops.add(0);
                continue;
            }
            final int writerIndex = readerMetadata.getWriterIndex(readerColumnIndex);
            final int recordIndex = columnVersionReader.getRecordIndex(partitionTimestamp, writerIndex);
            if (recordIndex > -1) {
                columnTops.add(columnVersionReader.getColumnTopByIndex(recordIndex));
            } else if (columnVersionReader.getColumnTopPartitionTimestamp(writerIndex) <= partitionTimestamp) {
                columnTops.add(0); // column exists from start, no top
            } else {
                columnTops.add(absentColumnTop); // column doesn't exist - all-null
            }
        }
    }
}
