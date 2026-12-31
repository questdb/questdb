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

import io.questdb.griffin.batch.BatchView;
import io.questdb.griffin.batch.BufferOwner;
import io.questdb.griffin.batch.ColumnBuffer;
import io.questdb.griffin.batch.ColumnView;
import io.questdb.griffin.batch.ExecutionMemory;
import io.questdb.griffin.batch.KeptBlock;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.TableUtils;
import io.questdb.cairo.arr.ArrayView;
import io.questdb.cairo.idx.CoveredValues;
import io.questdb.cairo.idx.CoveringRow;
import io.questdb.cairo.idx.CoveringRowCursor;
import io.questdb.cairo.sql.CoveredColumnDecoder;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.griffin.batch.kernel.NativeCovering;
import io.questdb.griffin.engine.functions.constants.ArrayConstant;
import io.questdb.std.IntHashSet;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Unsafe;
import io.questdb.std.Vect;
import org.jetbrains.annotations.Nullable;

import java.util.Arrays;

/**
 * The columns of the rows that a driver reads from a covering index: their values come from the index, a run of rows at a
 * time, and go to the buffers that the batches of these rows read.
 */
final class CoveredIndexRows implements QuietCloseable {
    // the place of a query column among those that the index covers, or -1 for the key
    private final int[] mapping;
    private final RecordMetadata metadata;
    private final ObjList<SymbolTable> symbols;
    private final CoveredValues values = new CoveredValues();
    private final ObjList<ColumnBuffer> latestBuffers;
    private final long[] latestAddrs;
    private final int[] latestTags;
    private final int[] latestWidths;
    private final boolean isAllFixed;
    private boolean isLatestSlabAllowed;
    private int latestCount;
    private long latestRowsAddr;
    private boolean usesLatestSlab;
    private @Nullable ExecutionMemory slabMemory;
    private @Nullable KeptBlock latestSlab;
    private @Nullable BufferOwner symbolOwner;
    private @Nullable MemoryTracker tracker;

    CoveredIndexRows(RecordMetadata metadata, int[] mapping) {
        this.metadata = metadata;
        this.mapping = mapping;
        this.symbols = new ObjList<>(mapping.length);
        this.symbols.setPos(mapping.length);
        this.latestBuffers = new ObjList<>(mapping.length);
        this.latestBuffers.setPos(mapping.length);
        this.latestAddrs = new long[mapping.length];
        this.latestTags = new int[mapping.length];
        this.latestWidths = new int[mapping.length];
        boolean allFixed = true;
        for (int i = 0; i < mapping.length; i++) {
            final int type = metadata.getColumnType(i);
            final int tag = ColumnType.tagOf(type);
            latestTags[i] = tag;
            final int width = mapping[i] == -1 ? Integer.BYTES
                    : ColumnType.isArray(type) || ColumnType.isVarSize(type) ? 0 : ColumnType.sizeOf(type);
            if (width <= 0) {
                latestWidths[i] = 0;
                allFixed = false;
            } else {
                latestWidths[i] = width;
            }
        }
        this.isAllFixed = allFixed;
    }

    @Override
    public void close() {
        latestSlab = Misc.free(latestSlab);
        slabMemory = null;
        symbolOwner = null;
        tracker = null;
        usesLatestSlab = false;
        latestRowsAddr = 0;
    }

    /**
     * Appends rows {@code [first, first + count)} of the run that {@code cursor} read last, whose symbol is
     * {@code symbolKey}, to the columns of {@code output}, in the order of the cursor.
     */
    void append(BatchView output, CoveringRowCursor cursor, int symbolKey, int first, int count, boolean isBackward) {
        for (int i = 0; i < mapping.length; i++) {
            appendColumn(cursor, mapping[i], symbolKey, first, count, isBackward, output.getBuffer(i, metadata.getColumnType(i)));
        }
    }

    /**
     * Appends one covered row from {@code cursor} (such as a {@code SourceRowCursor} over a residual Delta
     * partition), whose raw symbol key is {@code symbolKey}, directly into the buffers of {@code output}.
     */
    void appendCoveringRow(BatchView output, CoveringRow cursor, int symbolKey) {
        for (int i = 0; i < mapping.length; i++) {
            final int include = mapping[i];
            final int type = metadata.getColumnType(i);
            final ColumnBuffer buffer = output.getBuffer(i, type);
            if (include == -1) {
                Unsafe.putInt(buffer.appendFixedRows(1), symbolKey);
            } else if (latestWidths[i] > 0) {
                final long addr = buffer.appendFixedRows(1);
                final int tag = latestTags[i];
                switch (tag) {
                    case ColumnType.DOUBLE -> Unsafe.putDouble(addr, cursor.getCoveredDouble(include));
                    case ColumnType.LONG, ColumnType.TIMESTAMP, ColumnType.DATE, ColumnType.GEOLONG,
                         ColumnType.DECIMAL64 -> Unsafe.putLong(addr, cursor.getCoveredLong(include));
                    case ColumnType.INT, ColumnType.SYMBOL, ColumnType.IPv4, ColumnType.GEOINT, ColumnType.DECIMAL32 ->
                            Unsafe.putInt(addr, cursor.getCoveredInt(include));
                    default -> CoveredColumnDecoder.writeFixedWidthCovered(addr, 0, tag, cursor, include);
                }
            } else {
                final int tag = latestTags[i];
                switch (tag) {
                    case ColumnType.VARCHAR -> buffer.appendVarchar(cursor.getCoveredVarcharA(include));
                    case ColumnType.STRING -> buffer.appendStr(cursor.getCoveredStrA(include));
                    case ColumnType.BINARY -> buffer.appendBinary(cursor.getCoveredBin(include));
                    case ColumnType.ARRAY -> {
                        final ArrayView value = cursor.getCoveredArray(include, type);
                        buffer.appendArray(value == null ? ArrayConstant.NULL : value);
                    }
                    default -> throw CairoException.critical(0)
                            .put("unsupported covered column type [tag=").put(tag).put(']');
                }
            }
        }
    }

    /**
     * Empties the columns of {@code output}.
     */
    void begin(BatchView output) {
        usesLatestSlab = false;
        latestRowsAddr = 0;
        for (int i = 0; i < mapping.length; i++) {
            output.getBuffer(i, metadata.getColumnType(i)).clear();
        }
    }

    /**
     * Empties and pre-sizes fixed-width columns for up to {@code expectedRows} single-row appends.
     * When all covered columns are fixed-width, packs row ids and all column buffers into a single
     * {@link KeptBlock} slab backed by {@link ExecutionMemory} to avoid per-execution malloc/free.
     */
    boolean beginLatest(BatchView output, int expectedRows) {
        latestCount = 0;
        if (isAllFixed && isLatestSlabAllowed && expectedRows > 0 && latestSlab != null) {
            long offset = ((long) expectedRows * Integer.BYTES + 7L) & ~7L;
            for (int i = 0; i < mapping.length; i++) {
                offset += ((long) expectedRows * latestWidths[i] + 7L) & ~7L;
            }
            final long base = latestSlab.get(offset, tracker);
            latestRowsAddr = base;
            long colOffset = ((long) expectedRows * Integer.BYTES + 7L) & ~7L;
            for (int i = 0; i < mapping.length; i++) {
                latestAddrs[i] = base + colOffset;
                colOffset += ((long) expectedRows * latestWidths[i] + 7L) & ~7L;
            }
            usesLatestSlab = true;
            return true;
        }
        usesLatestSlab = false;
        latestRowsAddr = 0;
        for (int i = 0; i < mapping.length; i++) {
            final ColumnBuffer buf = output.getBuffer(i, metadata.getColumnType(i));
            buf.clear();
            latestBuffers.setQuick(i, buf);
            latestAddrs[i] = expectedRows > 0 && latestWidths[i] > 0 ? buf.appendFixedRows(expectedRows) : 0;
        }
        return false;
    }

    /**
     * Appends one single-row covered result directly into the pre-sized buffers from {@link #beginLatest}.
     */
    void appendLatest(CoveringRowCursor cursor, int symbolKey, int rowId) {
        final int row = latestCount++;
        if (usesLatestSlab) {
            Unsafe.putInt(latestRowsAddr + ((long) row << 2), rowId);
        }
        for (int i = 0; i < mapping.length; i++) {
            final int include = mapping[i];
            final int width = latestWidths[i];
            if (include == -1) {
                Unsafe.putInt(latestAddrs[i] + ((long) row << 2), symbolKey);
            } else if (width > 0) {
                final long addr = latestAddrs[i] + (long) row * width;
                final int tag = latestTags[i];
                switch (tag) {
                    case ColumnType.DOUBLE -> Unsafe.putDouble(addr, cursor.getCoveredDouble(include));
                    case ColumnType.LONG, ColumnType.TIMESTAMP, ColumnType.DATE, ColumnType.GEOLONG,
                         ColumnType.DECIMAL64 -> Unsafe.putLong(addr, cursor.getCoveredLong(include));
                    case ColumnType.INT, ColumnType.SYMBOL, ColumnType.IPv4, ColumnType.GEOINT, ColumnType.DECIMAL32 ->
                            Unsafe.putInt(addr, cursor.getCoveredInt(include));
                    default -> CoveredColumnDecoder.writeFixedWidthCovered(addr, 0, tag, cursor, include);
                }
            } else {
                appendColumn(cursor, include, symbolKey, 0, 1, true, latestBuffers.getQuick(i));
            }
        }
    }

    /**
     * Truncates pre-sized fixed-width buffers from {@link #beginLatest} to the actual appended row count.
     */
    void finishLatest() {
        if (usesLatestSlab) {
            return;
        }
        for (int i = 0; i < mapping.length; i++) {
            final ColumnBuffer buf = latestBuffers.getQuick(i);
            if (latestWidths[i] > 0 && buf != null) {
                buf.truncate(latestCount);
            }
            latestBuffers.setQuick(i, null);
            latestAddrs[i] = 0;
        }
    }

    boolean usesLatestSlab() {
        return usesLatestSlab;
    }

    int latestCount() {
        return latestCount;
    }

    long latestRowsAddress() {
        return latestRowsAddr;
    }

    void publishLatestSlab(BatchView output, int first, int rowCount) {
        for (int i = 0; i < mapping.length; i++) {
            final ColumnView column = output.getColumn(i);
            final SymbolTable symbolTable = symbols.getQuick(i);
            column.of(ColumnView.LAYOUT_FIXED, latestAddrs[i], (long) latestCount * latestWidths[i], 0, 0, symbolTable);
            column.markLasting();
            if (symbolTable != null) {
                column.setSymbolOwner(symbolOwner);
            }
            column.mapIdentity(first, 1);
        }
        output.setRowCount(rowCount);
    }

    /**
     * Gives {@code columns} of {@code output} the {@code count} rows of the run that {@code cursor} read last.
     */
    void bindCandidates(BatchView output, IntHashSet columns, CoveringRowCursor cursor, int symbolKey, int count) {
        for (int i = 0, n = columns.size(); i < n; i++) {
            final int columnIndex = columns.get(i);
            final ColumnBuffer buffer = output.getBuffer(columnIndex, metadata.getColumnType(columnIndex));
            buffer.clear();
            // a latest read goes backward
            appendColumn(cursor, mapping[columnIndex], symbolKey, 0, count, true, buffer);
            final ColumnView column = output.getColumn(columnIndex);
            final SymbolTable symbolTable = symbols.getQuick(columnIndex);
            buffer.publish(column, symbolTable);
            if (symbolTable != null) {
                column.setSymbolOwner(symbolOwner);
            }
        }
        output.setRowCount(count);
    }

    void open(ObjList<SymbolTable> symbolTables, @Nullable BufferOwner symbolOwner, @Nullable ExecutionMemory memory, @Nullable MemoryTracker tracker, boolean allowLatestSlab) {
        for (int i = 0; i < mapping.length; i++) {
            symbols.setQuick(i, symbolTables.getQuick(i));
        }
        this.symbolOwner = symbolOwner;
        this.tracker = tracker;
        this.isLatestSlabAllowed = allowLatestSlab;
        if (isAllFixed && isLatestSlabAllowed && (latestSlab == null || slabMemory != memory)) {
            Misc.free(latestSlab);
            slabMemory = memory;
            latestSlab = new KeptBlock(memory);
        }
    }

    /**
     * Publishes {@code rowCount} rows of the columns of {@code values}, which {@code owner} holds, to {@code output}: those
     * that INTs at {@code places} name, or, where that is 0, the first ones.
     */
    void publish(BatchView values, BatchView output, long places, int first, int rowCount, @Nullable BufferOwner owner) {
        for (int i = 0; i < mapping.length; i++) {
            final ColumnView column = output.getColumn(i);
            final SymbolTable symbolTable = symbols.getQuick(i);
            values.getBuffer(i, metadata.getColumnType(i)).publish(column, symbolTable);
            column.setDataOwner(column.getLayout() == ColumnView.LAYOUT_ABSENT ? null : owner);
            if (symbolTable != null) {
                column.setSymbolOwner(symbolOwner);
            }
            if (places != 0) {
                column.mapIndexed(places, owner);
            } else if (first > 0) {
                column.mapIdentity(first, 1);
            }
        }
        output.setRowCount(rowCount);
    }

    void release() {
        for (int i = 0; i < mapping.length; i++) {
            symbols.setQuick(i, null);
            latestBuffers.setQuick(i, null);
        }
        Arrays.fill(latestAddrs, 0);
        latestCount = 0;
        latestRowsAddr = 0;
        usesLatestSlab = false;
        isLatestSlabAllowed = false;
        symbolOwner = null;
        tracker = null;
        if (latestSlab != null) {
            latestSlab.release();
        }
    }

    private void appendColumn(CoveringRowCursor cursor, int include, int symbolKey, int first, int count, boolean isBackward, ColumnBuffer buffer) {
        final int type = buffer.getType();
        if (include == -1) {
            final long addr = buffer.appendFixedRows(count);
            if (count == 1) {
                Unsafe.putInt(addr, symbolKey);
            } else {
                Vect.setMemoryInt(addr, symbolKey, count);
            }
        } else if (ColumnType.isArray(type)) {
            // the driver of the type knows where the elements of an array may lie
            for (int i = first; i < first + count; i++) {
                cursor.positionInRun(i);
                final ArrayView value = cursor.getCoveredArray(include, type);
                buffer.appendArray(value == null ? ArrayConstant.NULL : value);
            }
        } else if (ColumnType.isVarSize(type)) {
            for (int done = 0; done < count; done += values.count) {
                cursor.locateTexts(include, first + done, count - done, values);
                buffer.appendTexts(values, isBackward);
            }
        } else {
            appendValues(cursor, include, first, count, isBackward, buffer.appendFixedRows(count), type);
        }
    }

    private void appendValues(CoveringRowCursor cursor, int include, int first, int count, boolean isBackward, long address, int type) {
        final int tag = ColumnType.tagOf(type);
        if (count == 1) {
            // a read of one value costs less than the call that reads many
            cursor.positionInRun(first);
            CoveredColumnDecoder.writeFixedWidthCovered(address, 0, tag, cursor, include);
            return;
        }
        cursor.locateValues(include, first, count, values);
        if (values.address == 0) {
            TableUtils.setNull(type, address, count);
        } else {
            NativeCovering.read(values.address, values.size, values.isPacked, ColumnType.sizeOf(type), tag == ColumnType.DOUBLE || tag == ColumnType.FLOAT,
                    values.first, count, isBackward, address);
        }
    }
}
