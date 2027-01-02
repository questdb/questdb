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

package io.questdb.griffin.batch.scan;

import io.questdb.griffin.batch.ColumnView;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.ParquetColumnTypeConverter;
import io.questdb.cairo.sql.PageFrameMemory;
import io.questdb.std.Decimal128;
import io.questdb.std.Decimal256;
import io.questdb.std.Decimal64;
import io.questdb.std.DirectIntList;
import io.questdb.std.DirectLongList;
import io.questdb.std.IntList;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Unsafe;
import io.questdb.std.str.DirectUtf8String;
import io.questdb.std.str.StringSink;
import io.questdb.std.str.Utf8StringSink;
import org.jetbrains.annotations.Nullable;

/**
 * The columns of decoded Parquet frames that keep the type they had when their partition became Parquet, converted to
 * their current type. The decoder converts between two fixed-size types, and between two variable-size ones, itself;
 * this converts between a fixed-size and a variable-size type, and from SYMBOL to a fixed-size type, with the
 * converters of the out-of-order merge, which follow the cast, parse and NULL rules of the native ALTER. It converts all
 * rows of a column in the decoded window once, into buffers it owns and charges to the query until it converts the column of
 * another window. The batches of a window hold the storage the conversions live in, so the source converts the next
 * window into other storage while they read.
 */
final class ConvertedColumns implements QuietCloseable {
    // per column: aux address, aux capacity, data address, data capacity
    private static final int BUFFER_STRIDE = 4;
    private static final int MEMORY_TAG = MemoryTag.NATIVE_DEFAULT;
    private final LongList buffers = new LongList(0);
    private final Decimal128 decimal128 = new Decimal128();
    private final Decimal256 decimal256 = new Decimal256();
    private final Decimal64 decimal64 = new Decimal64();
    // per column: the decode generation of the values its conversion holds, see PageFrameMemory#getDecodeGeneration
    private final LongList generations = new LongList(0);
    // per column: the layout, aux size and data size of the conversion its buffers hold
    private final IntList layouts = new IntList(0);
    private final LongList sizes = new LongList(0);
    private final LongList windows = new LongList(0);
    private final StringSink utf16Sink = new StringSink();
    private final Utf8StringSink utf8Sink = new Utf8StringSink();
    private final DirectUtf8String utf8View = new DirectUtf8String();
    private int columnCount;
    // the columns publish() converted since the conversions were built
    private long conversionCount;
    // the memory whose values the conversions hold, null when no conversion may serve a publish
    private @Nullable PageFrameMemory convertedMemory;
    private MemoryTracker memoryTracker;

    @Override
    public void close() {
        for (int i = 0, n = buffers.size(); i < n; i += 2) {
            Unsafe.free(buffers.getQuick(i), buffers.getQuick(i + 1), MEMORY_TAG, memoryTracker);
        }
        buffers.clear();
        convertedMemory = null;
        memoryTracker = null;
    }

    /**
     * Prepares the conversions of {@code columnCount} columns for an execution, which {@code memoryTracker} charges.
     */
    void of(int columnCount, @Nullable MemoryTracker memoryTracker) {
        close();
        this.memoryTracker = memoryTracker;
        this.columnCount = columnCount;
    }

    boolean publish(PageFrameMemory frameMemory, int rowHi, int columnIndex, int type, ColumnView view) {
        final int sourceType = frameMemory.getSourceColumnType(columnIndex);
        if (sourceType == -1) {
            return false;
        }
        final boolean isFixedSource = sourceType >= 0;
        if ((isFixedSource ? frameMemory.getPageAddress(columnIndex) : frameMemory.getAuxPageAddress(columnIndex)) == 0) {
            view.ofAbsent();
            return true;
        }
        beginConversions();
        final DirectLongList topRows = frameMemory.getColumnTopRows();
        final long topSlot = (long) PageFrameMemory.COLUMN_TOP_ROWS_STRIDE * (frameMemory.getColumnOffset() + columnIndex);
        final int rowLo = (int) topRows.get(topSlot + 2);
        if (convertedMemory != frameMemory) {
            layouts.setAll(frameMemory.getColumnCount(), ColumnView.LAYOUT_ABSENT);
            convertedMemory = frameMemory;
        }
        final long generation = frameMemory.getDecodeGeneration(columnIndex);
        final long window = ((long) rowLo << 32) | rowHi;
        if (layouts.getQuick(columnIndex) == ColumnView.LAYOUT_ABSENT || windows.getQuick(columnIndex) != window
                || generations.getQuick(columnIndex) != generation) {
            // a conversion that fails leaves no window behind, so the next publish of the window converts again
            layouts.setQuick(columnIndex, ColumnView.LAYOUT_ABSENT);
            final int rowCount = rowHi - rowLo;
            if (isFixedSource) {
                final long source = frameMemory.getPageAddress(columnIndex) + ((long) rowLo << ColumnType.pow2SizeOf(sourceType));
                convertFixedToVar(source, rowCount, columnIndex, sourceType, type, topRows.get(topSlot), topRows.get(topSlot + 1), 0, null);
            } else {
                final int sourceTag = (-sourceType) & 0xFF;
                final long aux = frameMemory.getAuxPageAddress(columnIndex) + ColumnType.getDriver(sourceTag).getAuxVectorOffset(rowLo);
                convertVarToFixed(frameMemory.getPageAddress(columnIndex), aux, rowCount, columnIndex, sourceTag, type, null);
            }
            windows.setQuick(columnIndex, window);
            generations.setQuick(columnIndex, generation);
            conversionCount++;
        }
        final int slot = BUFFER_STRIDE * columnIndex;
        final long dataShift = isFixedSource ? 0 : (long) rowLo << ColumnType.pow2SizeOf(type);
        final long auxShift = isFixedSource ? ColumnType.getDriver(type).getAuxVectorOffset(rowLo) : 0;
        view.of(
                layouts.getQuick(columnIndex),
                buffers.getQuick(slot + 2) - dataShift,
                sizes.getQuick(2 * columnIndex + 1) + dataShift,
                buffers.getQuick(slot) - auxShift,
                sizes.getQuick(2 * columnIndex) + auxShift,
                null
        );
        return true;
    }

    /**
     * Binds {@code target}, column {@code columnIndex}, to the values of the {@code rows} of a frame, which it converts.
     */
    void gather(long data, long aux, int columnIndex, int sourceType, int type, long topRows, long topCount, long topRowsFrameRowLo, DirectIntList rows, ColumnView target) {
        final int count = (int) rows.size();
        beginConversions();
        if (sourceType >= 0) {
            convertFixedToVar(data, count, columnIndex, sourceType, type, topRows, topCount, topRowsFrameRowLo, rows);
        } else {
            convertVarToFixed(data, aux, count, columnIndex, (-sourceType) & 0xff, type, rows);
        }
        final int slot = BUFFER_STRIDE * columnIndex;
        target.of(layouts.getQuick(columnIndex), buffers.getQuick(slot + 2), sizes.getQuick(2 * columnIndex + 1),
                buffers.getQuick(slot), sizes.getQuick(2 * columnIndex), null);
        target.mapIdentity(0);
    }

    long getCapacity() {
        long size = 0;
        for (int i = 1; i < buffers.size(); i += 2) {
            size += buffers.getQuick(i);
        }
        return size;
    }

    long getConversionCount() {
        return conversionCount;
    }

    void invalidate() {
        convertedMemory = null;
    }

    /**
     * Makes room for the conversions of the execution, before its first one: most executions convert no column.
     */
    private void beginConversions() {
        if (buffers.size() == 0) {
            buffers.setAll(BUFFER_STRIDE * columnCount, 0);
            layouts.setAll(columnCount, ColumnView.LAYOUT_ABSENT);
            sizes.setAll(2 * columnCount, 0);
            windows.setPos(columnCount);
            generations.setPos(columnCount);
        }
    }

    private void convertFixedToVar(long sourceAddress, int rowCount, int columnIndex, int sourceType, int type, long topRowsAddress, long topRowCount, long topRowsFrameRowLo, @Nullable DirectIntList rows) {
        final long auxSize = ColumnType.getDriver(type).getAuxVectorSize(rowCount);
        final int slot = BUFFER_STRIDE * columnIndex;
        if (ColumnType.isVarchar(type)) {
            final long dataSize = ParquetColumnTypeConverter.estimateVarcharDataSize(sourceType, rowCount);
            final long aux = reserve(slot, auxSize);
            final long data = reserve(slot + 2, dataSize);
            ParquetColumnTypeConverter.convertFixedColumnToVarchar(sourceType, sourceAddress, rowCount, rows, topRowsAddress, topRowCount, topRowsFrameRowLo,
                    aux, data, dataSize, utf8Sink);
            setConversion(columnIndex, ColumnView.LAYOUT_VARCHAR, auxSize, dataSize);
        } else {
            assert ColumnType.tagOf(type) == ColumnType.STRING;
            final long dataSize = ParquetColumnTypeConverter.estimateStringDataSize(sourceType, rowCount);
            final long aux = reserve(slot, auxSize);
            final long data = reserve(slot + 2, dataSize);
            ParquetColumnTypeConverter.convertFixedColumnToString(sourceType, sourceAddress, rowCount, rows, topRowsAddress, topRowCount, topRowsFrameRowLo,
                    aux, data, dataSize, utf16Sink);
            setConversion(columnIndex, ColumnView.LAYOUT_STRING, auxSize, dataSize);
        }
    }

    // a VARCHAR source decodes as VARCHAR_SLICE, a STRING source as STRING
    private void convertVarToFixed(long source, long aux, int rowCount, int columnIndex, int sourceTag, int type, @Nullable DirectIntList rows) {
        final long dataSize = (long) rowCount * ColumnType.sizeOf(type);
        final long data = reserve(BUFFER_STRIDE * columnIndex + 2, dataSize);
        ParquetColumnTypeConverter.convertVarColumnToFixed(sourceTag, type, source, aux, rowCount, rows, data, utf8View, utf16Sink, decimal64, decimal128, decimal256);
        setConversion(columnIndex, ColumnView.LAYOUT_FIXED, 0, dataSize);
    }

    /**
     * The address of the buffer at {@code slot} of {@link #buffers}, grown to at least {@code size} bytes.
     */
    private long reserve(int slot, long size) {
        final long capacity = buffers.getQuick(slot + 1);
        if (capacity < size) {
            buffers.setQuick(slot, Unsafe.realloc(buffers.getQuick(slot), capacity, size, MEMORY_TAG, memoryTracker));
            buffers.setQuick(slot + 1, size);
        }
        return buffers.getQuick(slot);
    }

    private void setConversion(int columnIndex, int layout, long auxSize, long dataSize) {
        layouts.setQuick(columnIndex, layout);
        sizes.setQuick(2 * columnIndex, auxSize);
        sizes.setQuick(2 * columnIndex + 1, dataSize);
    }
}
