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

import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.std.DirectIntList;
import io.questdb.std.DirectLongList;
import io.questdb.std.IntHashSet;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.QuietCloseable;
import org.jetbrains.annotations.Nullable;

/**
 * The rows one driver's filter keeps across the batches of a window that its source reads in two phases, see
 * {@link LateFilterSource}: the filter's columns of every row first, then the other columns of the rows the filter
 * keeps. The source reads their payload in ascending order of the rows, and the filter emits it in scan order. The
 * source decides whether the filter collects the rows of a window.
 */
final class LateFilterRows implements QuietCloseable {
    // a window whose filter keeps at most one row in this many is sparse: the batches of the rows it keeps copy their
    // filter values, see mapFilterColumns, and a packed window of a decoded frame copies its VARCHAR values
    static final int SPARSE_WINDOW_ROWS_PER_KEPT_ROW = 4;
    final IntHashSet columns;
    boolean isCollecting;
    private final DirectLongList rows = new DirectLongList(0, MemoryTag.NATIVE_TABLE_READER, true);
    private int outputOffset;
    private LateFilterSource source;

    LateFilterRows(IntHashSet columns) {
        this.columns = columns;
    }

    /**
     * Whether a window of {@code windowRows} rows that keeps {@code keptRows} of them is sparse, see
     * {@link #SPARSE_WINDOW_ROWS_PER_KEPT_ROW}.
     */
    static boolean isSparseWindow(long keptRows, long windowRows) {
        return keptRows * SPARSE_WINDOW_ROWS_PER_KEPT_ROW <= windowRows;
    }

    @Override
    public void close() {
        rows.close();
        rows.setMemoryTracker(null);
        reset();
        if (source != null) {
            source.closeLateFilter();
            source = null;
        }
    }

    /**
     * Begins a window of the source, whose rows the filter collects, apart from those of the windows before it, when
     * {@code isCollecting}.
     */
    void beginWindow(boolean isCollecting) {
        rows.clear();
        outputOffset = -1;
        this.isCollecting = isCollecting;
    }

    boolean collect(BatchView input, DirectIntList selection, boolean isFailed) {
        final int count = (int) selection.size();
        source.sampleFilterRows(input, selection, isFailed);
        if (!isCollecting) {
            return false;
        }
        final boolean isLast = source.isLastFilterInput() || isFailed;
        final ColumnView column = input.getColumn(columns.get(0));
        rows.ensureCapacity(count);
        final int start = column.getIdentityStart();
        final int step = column.getIdentityStep();
        for (int i = 0; i < count; i++) {
            final int row = selection.get(i);
            ColumnView.checkIndex(row, input.getRowCount());
            rows.add(start + step * row);
        }
        if (isLast && rows.size() != 0) {
            if (step < 0) {
                for (int i = 0, j = (int) rows.size() - 1; i < j; i++, j--) {
                    final long row = rows.get(i);
                    rows.set(i, rows.get(j));
                    rows.set(j, row);
                }
            }
            source.readFilterPayload(rows);
            outputOffset = 0;
        }
        return true;
    }

    void emit(BatchView output) {
        if (hasOutput()) {
            outputOffset += source.emitFilterRows(output, rows, outputOffset);
        } else {
            output.setRowCount(0);
        }
    }

    boolean hasOutput() {
        return outputOffset >= 0 && outputOffset < rows.size();
    }

    /**
     * Maps the filter's columns of {@code output} onto {@code count} of the rows the filter kept, those of its list
     * from index {@code first} on, stepping by {@code step}, in {@code input}, the batch of the window the filter
     * evaluated; a column the window holds no value of stays absent. With {@code isSparse}, it copies their values into
     * the buffers of {@code output}, so that the batch keeps its rows and not the window. The rows take the first index
     * list of {@code output}. Returns the bytes it copied.
     */
    long mapFilterColumns(BatchView output, BatchView input, RecordMetadata metadata, int first, int step, int count, boolean isSparse) {
        final BatchMapping windowRows = output.getIntList(0);
        windowRows.clear();
        for (int i = 0; i < count; i++) {
            windowRows.add((int) rows.get(first + step * i));
        }
        long copiedBytes = 0;
        for (int i = 0, n = columns.size(); i < n; i++) {
            final int columnIndex = columns.get(i);
            final ColumnView view = output.getColumn(columnIndex);
            view.copyFrom(input.getColumn(columnIndex));
            if (view.getLayout() == ColumnView.LAYOUT_ABSENT) {
                view.mapIdentity(0);
            } else {
                view.mapIndexed(windowRows);
                if (isSparse) {
                    final ColumnBuffer buffer = output.getBuffer(columnIndex, metadata.getColumnType(columnIndex));
                    buffer.clear();
                    buffer.appendColumn(view, 0, count);
                    buffer.publish(view, view.getSymbolTable());
                    copiedBytes += buffer.getAppendedBytes();
                }
            }
        }
        return copiedBytes;
    }

    void open(LateFilterSource source, @Nullable MemoryTracker memoryTracker) {
        this.source = source;
        rows.setMemoryTracker(memoryTracker);
        reset();
    }

    long pendingRows() {
        return isCollecting && outputOffset < 0 ? rows.size() : 0;
    }

    void reset() {
        isCollecting = false;
        outputOffset = -1;
        rows.clear();
    }
}
