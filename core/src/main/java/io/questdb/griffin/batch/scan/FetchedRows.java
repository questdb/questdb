/*+*****************************************************************************
 *     ___                  _   ____  ____
 *    / _ \ _   _  ___  ___| |_|  _ \| __ )
 *   | | | | | | |/ _ \/ __| __| | | |  _ \
 *   | |_| | |_| |  __/\__ \ |_| |_| | |_) |
 *    \__\_\__,_|\___||___/\__|____/|____/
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

import io.questdb.griffin.batch.BatchView;
import io.questdb.griffin.batch.BufferOwner;
import io.questdb.griffin.batch.ColumnView;
import io.questdb.griffin.batch.ExecutionMemory;
import io.questdb.griffin.batch.KeptBlock;
import io.questdb.griffin.batch.NativeOutputs;
import io.questdb.griffin.batch.RetainedRows;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.sql.PageFrameAddressCache;
import io.questdb.cairo.sql.PartitionFormat;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.griffin.batch.kernel.NativeColumns;
import io.questdb.griffin.batch.kernel.NativeExpressions;
import io.questdb.griffin.batch.kernel.NativeRowBatch;
import io.questdb.griffin.batch.kernel.NativeRowFetch;
import io.questdb.griffin.batch.kernel.NativeTablePages;
import io.questdb.std.DirectIntList;
import io.questdb.std.DirectLongList;
import io.questdb.std.IntList;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Rows;
import io.questdb.std.Unsafe;
import org.jetbrains.annotations.Nullable;

/**
 * The rows of a {@link RowFetch}, which adds them by their ids, and their values, which it writes to the output of its consumer.
 * The fetch reads these frame by frame, a list of rows at a time, see {@link NativeRowFetch}, or finds all of them in mapped
 * pages, see {@link #readPages}. When built with an {@link ExecutionMemory}, the native fetch and its descriptions stay for
 * the next execution.
 */
public final class FetchedRows implements ExecutionMemory.Kept, QuietCloseable {
    /**
     * The bytes that a row takes in the lists of a fetch that reads frame by frame: its id, two entries of the sort of the
     * ids, and its number in its frame, for the decode and for the mapping of the columns.
     */
    static final int LIST_BYTES = Long.BYTES + 2 * 2 * Long.BYTES + Long.BYTES + Integer.BYTES;
    /**
     * The bytes that a row takes in the list of a fetch that finds all rows in mapped pages: its id.
     */
    public static final int MAPPED_LIST_BYTES = Long.BYTES;
    // the descriptions of the columns that a read has values of, of the ids, and of mapped pages with their columns
    private final KeptBlock descriptions;
    private final ColumnView ids = new ColumnView();
    private final boolean isAppending;
    // that of the fetch and its descriptions, which stay for the next execution then, or null
    private final @Nullable ExecutionMemory memory;
    // by published column: its place among the columns that the execution reads, or -1
    private final IntList places = new IntList();
    // by the columns that the execution reads: the column of the frames
    private final IntList sourceColumns = new IntList();
    private final ObjList<SymbolTable> symbolTables = new ObjList<>();
    private final IntList types = new IntList();
    // the Rust object, 0 before the first rows of an execution
    private long fetch;
    // the place of the first column of the fetch among those of the output
    private int firstColumn;
    private boolean hasRowIds;
    // whether the descriptions of the open execution's columns are written into descriptions
    private boolean isDescribed;
    // whether rows have been added to the native fetch since the last renew/release
    private boolean isDirty;
    private boolean isFixedSize;
    // the memory of the output of the last fetch
    private @Nullable NativeOutputs outputs;
    // keeps the dictionaries of the SYMBOL columns for a batch that outlives the execution, or null
    private @Nullable BufferOwner symbolOwner;
    private @Nullable MemoryTracker tracker;

    /**
     * {@code isAppending}: the consumer writes columns of its own to the output, before the fetch. {@code memory}: that of
     * the native fetch and its descriptions, which stay for the next execution then, or null.
     */
    public FetchedRows(boolean isAppending, @Nullable ExecutionMemory memory) {
        this.isAppending = isAppending;
        this.memory = memory;
        this.descriptions = new KeptBlock(memory);
    }

    @Override
    public void close() {
        destroy();
        descriptions.destroy();
        clearState();
    }

    @Override
    public void destroy() {
        if (fetch != 0) {
            NativeRowFetch.destroy(fetch);
            fetch = 0;
            if (memory != null) {
                memory.remove(this);
            }
        }
        isDescribed = false;
        isDirty = false;
    }

    @Override
    public void renew() {
        if (fetch != 0) {
            NativeRowFetch.renew(fetch, memory.getExcessBytes());
        }
        isDirty = false;
    }

    /**
     * Adds the {@code count} rows whose ids are {@code column}, a LONG, from row {@code from} on, plus {@code offset}.
     */
    public void add(ColumnView column, long offset, int from, int count) {
        if (!isDescribed) {
            prepare();
            isDescribed = true;
        }
        final long description = idsDescription();
        ids.copyFrom(column, from);
        ids.describe(description, ColumnType.LONG);
        Unsafe.putInt(description + NativeExpressions.COLUMN_DESC_LAYOUT_OFFSET, NativeExpressions.COLUMN_LAYOUT_ROW_ID);
        Unsafe.putLong(description + NativeExpressions.COLUMN_DESC_AUX_OFFSET, offset);
        isDirty = true;
        NativeRowFetch.add(fetch, description, count);
    }

    /**
     * Has the execution read published column {@code c}, one behind those added, of type {@code type}, from column
     * {@code sourceColumn} of the frames. {@code symbolTable}: that of a SYMBOL, or null.
     */
    public void addColumn(int c, int sourceColumn, int type, @Nullable SymbolTable symbolTable) {
        while (places.size() < c) {
            places.add(-1);
        }
        places.add(types.size());
        sourceColumns.add(sourceColumn);
        types.add(type);
        symbolTables.add(symbolTable);
        isFixedSize &= !ColumnType.isVarSize(type);
    }

    /**
     * Lists the rows of each frame, once each: a row then has a place among them.
     */
    void begin() {
        NativeRowFetch.begin(fetch);
    }

    /**
     * Has {@code column}, whose rows are those of the next {@link #read}, give the values of the {@code index}-th column of the
     * execution.
     */
    void bind(int index, ColumnView column) {
        column.describe(descriptions.getAddress() + (long) index * NativeExpressions.COLUMN_DESC_SIZE, types.getQuick(index));
    }

    /**
     * Ends the fetch, once every row of it was read: {@code output} has its rows.
     */
    public void end(BatchView output) {
        final long address = outputs.getAddress();
        if (hasRowIds) {
            output.setRowIds(0, -1).ofDescriptor(NativeRowBatch.column(address, firstColumn + types.size()), outputs.allocation, null);
        }
        output.setRowCount(NativeRowBatch.rowCount(address));
    }

    /**
     * The bytes of the memory that the rows take besides the output.
     */
    public long getCapacity() {
        return fetch != 0 ? NativeRowFetch.allocatedBytes(fetch) : 0;
    }

    /**
     * The columns that the execution reads.
     */
    int getColumnCount() {
        return types.size();
    }

    /**
     * The bytes that a row takes in the output besides those of the values whose size varies.
     */
    public long getEntryBytes() {
        long rowBytes = 0;
        for (int i = 0, n = types.size(); i < n; i++) {
            final int type = types.getQuick(i);
            rowBytes += ColumnType.isVarSize(type) ? ColumnType.getDriver(type).auxRowsToBytes(1) : ColumnType.sizeOf(type);
        }
        return rowBytes;
    }

    /**
     * The first of the frames that have rows of the fetch, which takes no {@link #begin}.
     */
    int getFirstFrame() {
        return NativeRowFetch.firstFrame(fetch);
    }

    /**
     * The {@code index}-th frame that has rows of the fetch, see {@link Rows}.
     */
    int getFrame(int index) {
        return NativeRowFetch.frame(fetch, index);
    }

    int getFrameCount() {
        return NativeRowFetch.frameCount(fetch);
    }

    /**
     * The last of the frames that have rows of the fetch, as {@link #getFirstFrame}.
     */
    int getLastFrame() {
        return NativeRowFetch.lastFrame(fetch);
    }

    /**
     * The place after that of the last row of the {@code index}-th frame.
     */
    int getPlaceHi(int index) {
        return NativeRowFetch.frameFirst(fetch, index) + NativeRowFetch.frameRows(fetch, index);
    }

    /**
     * The place of the first row of the {@code index}-th frame.
     */
    int getPlaceLo(int index) {
        return NativeRowFetch.frameFirst(fetch, index);
    }

    /**
     * The row at {@code place}, by its number in its frame.
     */
    long getRow(int place) {
        return Rows.toLocalRowID(NativeRowFetch.id(fetch, place));
    }

    /**
     * The bytes that a copy of the values of a row takes on average over the native frames of {@code frames}, or 0 without
     * any. The bytes of a VARCHAR stay in the pages.
     */
    long getRowBytes(PageFrameAddressCache frames) {
        long rowCount = 0;
        long valueBytes = 0;
        for (int frame = 0, n = frames.getFrameCount(); frame < n; frame++) {
            if (frames.getFrameFormat(frame) == PartitionFormat.NATIVE && !frames.isFrameCovered(frame)) {
                final long frameRows = frames.getFrameSize(frame);
                rowCount += frameRows;
                for (int i = 0, columnCount = isFixedSize ? 0 : types.size(); i < columnCount; i++) {
                    final int type = types.getQuick(i);
                    final long aux = frames.getAuxPageAddresses().get(frames.toColumnOffset(frame) + sourceColumns.getQuick(i));
                    if (ColumnType.isVarSize(type) && !ColumnType.isVarchar(type) && aux != 0) {
                        valueBytes += ColumnType.getDriver(type).getDataVectorSize(aux, 0, frameRows - 1);
                    }
                }
            }
        }
        if (rowCount == 0) {
            return 0;
        }
        return Numbers.ceilDiv(valueBytes, rowCount) + getEntryBytes();
    }

    int getSourceColumn(int index) {
        return sourceColumns.getQuick(index);
    }

    int getType(int index) {
        return types.getQuick(index);
    }

    /**
     * Starts an execution, whose columns {@link #addColumn} adds then. {@code symbolOwner} keeps their dictionaries for the
     * batches that outlive it, or is null. {@code hasRowIds}: the output gives the rows the ids that the scan gave them, see
     * {@link BatchView#getRowId}.
     */
    public void open(@Nullable MemoryTracker tracker, @Nullable BufferOwner symbolOwner, boolean hasRowIds) {
        if (memory == null && this.tracker != tracker) {
            destroy();
            descriptions.destroy();
        } else if (fetch != 0 && this.hasRowIds != hasRowIds) {
            destroy();
        }
        assert memory != null || fetch == 0 : "unkept fetch survived release";
        this.tracker = tracker;
        this.symbolOwner = symbolOwner;
        this.hasRowIds = hasRowIds;
        isDescribed = false;
        isFixedSize = true;
    }

    /**
     * Has {@code column} read published column {@code c}, see {@link RowFetch#publish}.
     */
    public void publish(int c, ColumnView column) {
        publish(c, places.getQuick(c), column);
    }

    /**
     * Has {@code column} read published column {@code c}, which has the place {@code place} among those that the last fetch
     * wrote.
     */
    public void publish(int c, int place, ColumnView column) {
        final SymbolTable symbolTable = symbolTables.getQuick(places.getQuick(c));
        column.ofDescriptor(NativeRowBatch.column(outputs.getAddress(), firstColumn + place), outputs.allocation, symbolTable);
        column.setSymbolOwner(symbolTable != null ? symbolOwner : null);
    }

    /**
     * Has the output take the values of the {@code count} rows from {@code place} on from the columns that {@link #bind} gave,
     * see {@link NativeRowFetch#read}.
     */
    void read(int place, int count, boolean isLasting) {
        NativeRowFetch.read(fetch, place, count, descriptions.getAddress(), types.size(), isLasting, outputs.getAddress());
    }

    /**
     * Has the output take the columns that {@code reader} reads of all rows, which are groups.
     */
    public void readGroups(GroupFetcher reader) {
        reader.fetch(fetch, outputs.getAddress(), firstColumn);
    }

    /**
     * Has the output take the values of all rows from the pages of {@code frames}, which have no rows to decode. {@code owner}
     * keeps the pages mapped for as long as anyone keeps the output.
     */
    void readPages(PageFrameAddressCache frames, BufferOwner owner) {
        final long address = idsDescription() + NativeExpressions.COLUMN_DESC_SIZE;
        // a scan that goes on may have moved the lists as it added frames
        Unsafe.putLong(address + NativeTablePages.DATA_OFFSET, frames.getPageAddresses().getAddress());
        Unsafe.putLong(address + NativeTablePages.DATA_SIZES_OFFSET, frames.getPageSizes().getAddress());
        Unsafe.putLong(address + NativeTablePages.AUX_OFFSET, frames.getAuxPageAddresses().getAddress());
        Unsafe.putLong(address + NativeTablePages.AUX_SIZES_OFFSET, frames.getAuxPageSizes().getAddress());
        Unsafe.putLong(address + NativeTablePages.FRAME_COUNT_OFFSET, frames.getFrameCount());
        Unsafe.putLong(address + NativeTablePages.STRIDE_OFFSET, frames.getColumnCount());
        NativeRowFetch.readPages(fetch, address, outputs.getAddress());
        outputs.setSource(owner);
    }

    /**
     * Discards pending row ids and any partial output buffers after a failed fetch so the caller can retry with fewer rows.
     */
    public void resetRows() {
        if (fetch != 0 && isDirty) {
            NativeRowFetch.renew(fetch, Long.MAX_VALUE);
            isDirty = false;
        }
        if (outputs != null) {
            outputs.clearOnRetry();
        }
    }

    /**
     * Ends the execution.
     */
    public void release() {
        if (memory == null) {
            destroy();
        } else if (fetch != 0 && isDirty) {
            // drop any rows of a fetch that ended before read, so a rewind within the execution starts clean
            NativeRowFetch.renew(fetch, 0);
        }
        descriptions.release();
        clearState();
    }

    private void clearState() {
        isDescribed = false;
        isDirty = false;
        ids.ofAbsent();
        outputs = null;
        places.clear();
        sourceColumns.clear();
        symbolTables.clear();
        types.clear();
        symbolOwner = null;
        tracker = null;
    }

    /**
     * Has the rows of the fetch go to {@code output}.
     */
    public void setOutput(BatchView output) {
        outputs = output.getNativeOutputs(NativeOutputs.Kind.ROWS);
        firstColumn = isAppending ? NativeRowBatch.columnCount(outputs.getAddress()) : 0;
        outputs.setFixedSize(isFixedSize && (!isAppending || outputs.isFixedSize()));
    }

    /**
     * Writes the rows from {@code place} on that lie before row {@code rowHi} of their frame, whose places end at
     * {@code placeHi}, to {@code rows}, as their distances from row {@code rowLo}, and returns their number.
     */
    int take(int place, int placeHi, long rowLo, long rowHi, DirectIntList rows) {
        final int room = placeHi - place;
        if (rows.getCapacity() < room) {
            rows.setCapacity(getRowCount());
        }
        final int count = NativeRowFetch.take(fetch, place, rowLo, rowHi, rows.getAddress(), room, true);
        rows.setPos(count);
        return count;
    }

    /**
     * Writes the rows to {@code rows}, as {@link #take(int, int, long, long, DirectIntList)} does.
     */
    int take(int place, int placeHi, long rowLo, long rowHi, DirectLongList rows) {
        final int room = placeHi - place;
        if (rows.getCapacity() < room) {
            rows.setCapacity(getRowCount());
        }
        final int count = NativeRowFetch.take(fetch, place, rowLo, rowHi, rows.getAddress(), room, false);
        rows.setPos(count);
        return count;
    }

    private void prepare() {
        final int columnCount = types.size();
        final long base = descriptions.get(descriptionsSize(), tracker);
        final long pages = base + (long) (columnCount + 1) * NativeExpressions.COLUMN_DESC_SIZE;
        final long pageColumns = pages + NativeTablePages.DESC_SIZE;
        Unsafe.putLong(pages + NativeTablePages.COLUMNS_OFFSET, pageColumns);
        Unsafe.putLong(pages + NativeTablePages.COLUMN_COUNT_OFFSET, columnCount);
        for (int i = 0; i < columnCount; i++) {
            NativeColumns.putColumn(
                    pageColumns + (long) i * NativeColumns.COLUMN_SIZE,
                    sourceColumns.getQuick(i),
                    types.getQuick(i)
            );
        }
        if (fetch == 0) {
            fetch = NativeRowFetch.create(ExecutionMemory.allocator(memory, MemoryTag.NATIVE_DEFAULT, tracker),
                    isAppending, hasRowIds, -RetainedRows.LOCATOR_OFFSET);
            if (memory != null) {
                memory.add(this);
            }
        }
    }

    private long descriptionsSize() {
        final int columnCount = types.size();
        return (long) (columnCount + 1) * NativeExpressions.COLUMN_DESC_SIZE + NativeTablePages.DESC_SIZE + NativeColumns.columnsSize(columnCount);
    }

    /**
     * The rows of the fetch, each once: no frame has more of them.
     */
    private int getRowCount() {
        return getPlaceHi(getFrameCount() - 1);
    }

    private long idsDescription() {
        return descriptions.getAddress() + (long) types.size() * NativeExpressions.COLUMN_DESC_SIZE;
    }

    /**
     * Writes group rows indexed by {@code fetch} into {@code rows}, starting at {@code firstColumn}.
     */
    @FunctionalInterface
    public interface GroupFetcher {
        void fetch(long fetch, long rows, int firstColumn);
    }
}
