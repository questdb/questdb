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

package io.questdb.griffin.batch;

import io.questdb.cairo.ColumnType;
import io.questdb.cairo.sql.PageFrameAddressCache;
import io.questdb.cairo.sql.PageFrameMemory;
import io.questdb.cairo.sql.PageFrameMemoryPool;
import io.questdb.cairo.sql.ParquetDecodeHint;
import io.questdb.cairo.sql.PartitionFormat;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.std.DirectIntList;
import io.questdb.std.DirectLongList;
import io.questdb.std.IntList;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Rows;
import io.questdb.std.Vect;
import org.jetbrains.annotations.Nullable;

final class BatchFrameGather implements QuietCloseable {
    // per frame, the first position of its rows among the rows a native gather groups by frame
    private final IntList frameStarts = new IntList();
    private final DirectLongList frameRows = new DirectLongList(0, MemoryTag.NATIVE_DEFAULT, true);
    // the local rows a native gather groups by frame
    private final DirectIntList grouped = new DirectIntList(0, MemoryTag.NATIVE_DEFAULT, true);
    private final @Nullable IntList mapping;
    private final DirectLongList ordered = new DirectLongList(0, MemoryTag.NATIVE_DEFAULT, true);
    private final DirectIntList rows = new DirectIntList(0, MemoryTag.NATIVE_DEFAULT, true);
    private final ColumnView source = new ColumnView();
    private final int[] types;
    private ConvertedColumns converted;
    // the publishes of the execution return to the frames of each other's rows
    private boolean isRevisiting;
    private MemoryTracker memoryTracker;
    // the owner the native pages that a publish maps keep readable through, or null
    private @Nullable BufferOwner nativePages;
    private PageFrameMemoryPool pages;
    private SymbolTableSource symbols;

    BatchFrameGather(RecordMetadata metadata, @Nullable IntList mapping) {
        this.mapping = mapping;
        types = new int[mapping != null ? mapping.size() : metadata.getColumnCount()];
        for (int i = 0; i < types.length; i++) {
            types[i] = metadata.getColumnType(sourceIndex(i));
        }
    }

    @Override
    public void close() {
        release();
    }

    void open(PageFrameMemoryPool pages, SymbolTableSource source, @Nullable MemoryTracker tracker) {
        open(pages, source, null, tracker);
    }

    /**
     * Binds an execution whose native frames {@code nativePages} keeps readable, so that the columns a publish maps
     * onto native pages carry it and a consumer can keep them.
     */
    void open(PageFrameMemoryPool pages, SymbolTableSource source, @Nullable BufferOwner nativePages, @Nullable MemoryTracker tracker) {
        this.nativePages = nativePages;
        this.pages = pages;
        symbols = source;
        ordered.setMemoryTracker(tracker);
        rows.setMemoryTracker(tracker);
        grouped.setMemoryTracker(tracker);
        frameRows.setMemoryTracker(tracker);
        memoryTracker = tracker;
    }

    int publish(DirectLongList matches, int lo, BatchView output, int column) {
        return publish(matches, lo, output, column, column);
    }

    /**
     * Publishes the rows {@code [lo, lo + count)} of {@code matches}, in their order, into the output from column
     * {@code column} on, through the output's index list {@code mappingSlot}: rows that all lie on one native frame map
     * its pages, and the rows of several frames, of Parquet frames, or with NULL rows ({@link Numbers#LONG_NULL}) are
     * gathered into the output's buffers, so that a batch holds every row asked for however the frames interleave. The
     * publishes of an execution that revisits its frames decode a Parquet frame whole, see {@link #revisitFrames}.
     */
    void publishInOrder(PageFrameAddressCache frames, DirectLongList matches, int lo, int count, BatchView output, int column, int mappingSlot) {
        final int frameIndex = frameOf(matches.get(lo));
        int n = 1;
        while (n < count && frameOf(matches.get(lo + n)) == frameIndex) {
            n++;
        }
        if (n == count && frameIndex >= 0 && frames.getFrameFormat(frameIndex) == PartitionFormat.NATIVE) {
            final PageFrameMemory frame = pages.navigateTo(frameIndex);
            try {
                if (!frame.hasColumnTypeCasts()) {
                    final BatchMapping slots = output.getIntList(mappingSlot);
                    if (slots.getCapacity() < n) {
                        slots.setCapacity(n);
                    }
                    slots.setPos(n);
                    for (int i = 0; i < n; i++) {
                        slots.set(i, (int) Rows.toLocalRowID(matches.get(lo + i)));
                    }
                    for (int k = 0; k < types.length; k++) {
                        final int index = sourceIndex(k);
                        column(frame, index, types[k], 0);
                        final ColumnView target = output.getColumn(column + k);
                        target.copyFrom(source);
                        target.isNativePage = true;
                        target.setDataOwner(nativePages);
                        if (ColumnType.isSymbol(types[k])) {
                            target.setSymbolTable(symbols.getSymbolTable(index));
                            target.setSymbolOwner(nativePages);
                        }
                        target.mapIndexed(slots);
                    }
                    output.setRowCount(n);
                    return;
                }
            } finally {
                pages.releaseFrameMemory();
            }
        }
        output.setRowCount(count);
        for (int i = 0; i < count; i++) {
            final int rowFrame = frameOf(matches.get(lo + i));
            if (rowFrame < 0 || !isRevisiting && frames.getFrameFormat(rowFrame) != PartitionFormat.NATIVE) {
                publish(matches, lo, output, column, mappingSlot);
                return;
            }
        }
        gatherFrames(matches, lo, count, output, column, mappingSlot);
    }

    void release() {
        frameRows.close();
        converted = Misc.free(converted);
        isRevisiting = false;
        rows.close();
        grouped.close();
        memoryTracker = null;
        nativePages = null;
        ordered.close();
        pages = null;
        symbols = null;
    }

    /**
     * Tells the gather that the publishes of the execution return to the frames of each other's rows, so that it
     * decodes a Parquet frame whole, for the later publishes to read from the pool's cache while the frames it keeps
     * decoded take at most {@code maxCachedBytes}, rather than decode the frame again for the rows of each.
     */
    void revisitFrames(long maxCachedBytes) {
        isRevisiting = true;
        pages.setParquetDecodeHint(ParquetDecodeHint.CYCLIC, maxCachedBytes);
    }

    private static int frameOf(long row) {
        return row == Numbers.LONG_NULL ? -1 : Rows.toPartitionIndex(row);
    }

    private int publish(DirectLongList matches, int lo, BatchView output, int column, int mappingSlot) {
        final int count = output.getRowCount();
        ordered.clear();
        ordered.ensureCapacity(2L * count);
        boolean sorted = true;
        long previous = 0;
        for (int i = 0; i < count; i++) {
            final long row = matches.get(lo + i);
            sorted &= Long.compareUnsigned(row, previous) >= 0;
            ordered.add(i);
            ordered.add(row);
            previous = row;
        }
        if (!sorted) {
            Vect.sort128BitAscInPlace(ordered.getAddress(), count);
        }
        fetch(output, column, mappingSlot, count);
        return column + types.length;
    }

    /**
     * Gathers the rows {@code [lo, lo + count)} of {@code matches}, which lie on frames that a navigation publishes
     * whole, native frames and the Parquet frames of publishes that revisit them, into the output's buffers frame by
     * frame, in their order within each frame, which reading a whole frame needs no other order for, and maps the output
     * rows onto them.
     */
    private void gatherFrames(DirectLongList matches, int lo, int count, BatchView output, int column, int mappingSlot) {
        int frameCount = 0;
        for (int i = 0; i < count; i++) {
            frameCount = Math.max(frameCount, frameOf(matches.get(lo + i)) + 1);
        }
        frameStarts.setAll(frameCount + 1, 0);
        for (int i = 0; i < count; i++) {
            frameStarts.increment(frameOf(matches.get(lo + i)) + 1);
        }
        for (int f = 0; f < frameCount; f++) {
            frameStarts.setQuick(f + 1, frameStarts.getQuick(f + 1) + frameStarts.getQuick(f));
        }
        // the local rows grouped by frame, and the position each output row takes among them
        final BatchMapping slots = output.getIntList(mappingSlot);
        if (slots.getCapacity() < count) {
            slots.setCapacity(count);
        }
        slots.setPos(count);
        if (grouped.getCapacity() < count) {
            grouped.setCapacity(count);
        }
        grouped.setPos(count);
        for (int i = 0; i < count; i++) {
            final long row = matches.get(lo + i);
            final int frameIndex = frameOf(row);
            final int position = frameStarts.getQuick(frameIndex);
            frameStarts.setQuick(frameIndex, position + 1);
            grouped.set(position, (int) Rows.toLocalRowID(row));
            slots.set(i, position);
        }
        for (int k = 0; k < types.length; k++) {
            output.getBuffer(column + k, types[k]).clear();
        }
        if (rows.getCapacity() < count) {
            rows.setCapacity(count);
        }
        for (int f = 0, rowLo = 0; f < frameCount; f++) {
            // the scatter moved the start of each frame's rows to the start of the next frame's
            final int rowHi = frameStarts.getQuick(f);
            if (rowHi > rowLo) {
                final int frameRowCount = rowHi - rowLo;
                Vect.memcpy(rows.getAddress(), grouped.getAddress() + ((long) rowLo << 2), (long) frameRowCount << 2);
                rows.setPos(frameRowCount);
                final PageFrameMemory frame = pages.navigateTo(f);
                try {
                    for (int k = 0; k < types.length; k++) {
                        column(frame, sourceIndex(k), types[k], -1);
                        output.getBuffer(column + k, types[k]).appendColumn(source, 0, frameRowCount);
                    }
                } finally {
                    pages.releaseFrameMemory();
                }
            }
            rowLo = rowHi;
        }
        publishBuffers(output, column, slots);
    }

    private void fetch(BatchView output, int column, int mappingSlot, int count) {
        final BatchMapping slots = output.getIntList(mappingSlot);
        if (slots.getCapacity() < count) {
            slots.setCapacity(count);
        }
        slots.setPos(count);
        for (int k = 0; k < types.length; k++) {
            output.getBuffer(column + k, types[k]).clear();
        }
        frameRows.clear();
        frameRows.ensureCapacity(count);
        int unique = 0;
        for (int i = 0; i < count; ) {
            final int frameIndex = frameOf(ordered.get(2L * i + 1));
            frameRows.clear();
            long previous = Numbers.LONG_NULL;
            for (; i < count; i++) {
                final long row = ordered.get(2L * i + 1);
                if (frameOf(row) != frameIndex) {
                    break;
                }
                if (frameRows.size() == 0 || row != previous) {
                    frameRows.add(Rows.toLocalRowID(row));
                    previous = row;
                    unique++;
                }
                slots.set(ordered.get(2L * i), unique - 1);
            }
            final int frameCount = (int) frameRows.size();
            if (frameIndex < 0) {
                source.ofAbsent();
                for (int k = 0; k < types.length; k++) {
                    output.getBuffer(column + k, types[k]).appendColumn(source, 0, frameCount);
                }
            } else {
                try {
                    final int first = (int) frameRows.get(0);
                    final int last = (int) frameRows.get(frameCount - 1);
                    final long span = (long) last - first + 1;
                    final boolean contiguous = span == frameCount;
                    final PageFrameMemory frame = frameCount > 1 && span <= 2L * frameCount
                            ? pages.navigateTo(frameIndex, first, Math.addExact(last, 1))
                            : pages.navigateToRows(frameIndex, frameRows);
                    if (!contiguous || frame.hasColumnTypeCasts()) {
                        rows.clear();
                        if (rows.getCapacity() < frameCount) {
                            rows.setCapacity(frameCount);
                        }
                        for (int j = 0; j < frameCount; j++) {
                            rows.add((int) frameRows.get(j));
                        }
                    }
                    for (int k = 0; k < types.length; k++) {
                        column(frame, sourceIndex(k), types[k], contiguous ? first : -1);
                        output.getBuffer(column + k, types[k]).appendColumn(source, 0, frameCount);
                    }
                } finally {
                    pages.releaseFrameMemory();
                }
            }
        }
        publishBuffers(output, column, slots);
    }

    private void publishBuffers(BatchView output, int column, BatchMapping slots) {
        for (int k = 0; k < types.length; k++) {
            final ColumnView target = output.getColumn(column + k);
            output.getBuffer(column + k, types[k]).publish(target, ColumnType.isSymbol(types[k]) ? symbols.getSymbolTable(sourceIndex(k)) : null);
            target.mapIndexed(slots);
        }
    }

    private int sourceIndex(int i) {
        return mapping != null ? mapping.getQuick(i) : i;
    }

    private void column(PageFrameMemory frame, int index, int type, int first) {
        final long data = frame.getPageAddress(index);
        final long aux = frame.getAuxPageAddress(index);
        final int sourceType = frame.getSourceColumnType(index);
        final boolean varSize = sourceType == -1 ? ColumnType.isVarSize(type) : sourceType < 0;
        if ((varSize ? aux : data) == 0) {
            source.ofAbsent();
        } else if (sourceType == -1) {
            source.of(ColumnView.layoutOf(type, frame.getFrameFormat() == PartitionFormat.PARQUET), data, frame.getPageSize(index),
                    aux, frame.getAuxPageSizes().get(frame.getColumnOffset() + index), null);
            if (first >= 0) {
                source.mapIdentity(first);
            } else {
                source.mapIndexed(rows.getAddress());
            }
        } else {
            if (converted == null) {
                converted = new ConvertedColumns();
                converted.of(1, memoryTracker);
            }
            final DirectLongList tops = frame.getColumnTopRows();
            final long top = (long) PageFrameMemory.COLUMN_TOP_ROWS_STRIDE * (frame.getColumnOffset() + index);
            converted.gather(data, aux, sourceType, type, tops.get(top), tops.get(top + 1), tops.get(top + 2), rows, source);
        }
    }
}
