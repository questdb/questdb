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
import io.questdb.cairo.arr.ArrayView;
import io.questdb.cairo.idx.CoveringRowCursor;
import io.questdb.cairo.sql.CoveredColumnDecoder;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.griffin.engine.functions.constants.ArrayConstant;
import io.questdb.std.DirectIntList;
import io.questdb.std.DirectLongList;
import io.questdb.std.IntHashSet;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Vect;

import java.util.Arrays;

final class CoveredIndexRows implements QuietCloseable {
    private final ColumnView fixed = new ColumnView();
    private final DirectIntList runRows = new DirectIntList(0, MemoryTag.NATIVE_DEFAULT, true);
    private final int[] mapping;
    private final RecordMetadata metadata;
    private final DirectLongList positions = new DirectLongList(16, MemoryTag.NATIVE_DEFAULT, true);
    private final SymbolTable[] symbols;
    private DirectIntList order;
    // the covered values of the morsel the source reads, which the morsel's storage owns
    private BatchView values;

    CoveredIndexRows(RecordMetadata metadata, int[] mapping) {
        this.metadata = metadata;
        this.mapping = mapping;
        this.symbols = new SymbolTable[mapping.length];
    }

    @Override
    public void close() {
        Misc.free(positions);
        Misc.free(runRows);
    }

    /**
     * Writes the values of the next morsel to {@code values}, a view the morsel's storage owns.
     */
    void bind(BatchView values) {
        this.values = values;
    }

    void appendRuns(CoveringRowCursor cursor, int symbolKey, int rowOffset, boolean backward) {
        int count;
        while ((count = readRun(cursor, BatchRuntime.BATCH_ROW_COUNT)) > 0) {
            append(cursor, symbolKey, rowOffset, 0, count, backward);
        }
    }

    int readRun(CoveringRowCursor cursor, int limit) {
        return cursor.readRun(runRows, limit);
    }

    void append(CoveringRowCursor cursor, int symbolKey, int rowOffset, int first, int count, boolean backward) {
        final int base = (int) positions.size();
        for (int col = 0; col < mapping.length; col++) {
            final int type = metadata.getColumnType(col);
            final ColumnBuffer buffer = values.getBuffer(col, type);
            if (base == 0) {
                buffer.clear();
            }
            appendColumn(cursor, mapping[col], symbolKey, type, first, count, backward, buffer);
        }
        for (int i = 0; i < count; i++) {
            positions.add(Numbers.encodeLowHighInts(base + i, rowOffset + runRows.get(first + i)));
        }
    }

    void bindCandidates(CoveringRowCursor cursor, int symbolKey, BatchView output, IntHashSet columns, int count, long rowIdOffset) {
        for (int i = 0; i < columns.size(); i++) {
            final int col = columns.get(i);
            final int type = metadata.getColumnType(col);
            if (mapping[col] >= 0 && !ColumnType.isVarSize(type) && bindFixed(cursor, mapping[col], type, true, output.getColumn(col), symbols[col])) {
                continue;
            }
            final ColumnBuffer buffer = output.getBuffer(col, type);
            buffer.clear();
            appendColumn(cursor, mapping[col], symbolKey, type, 0, count, true, buffer);
            buffer.publish(output.getColumn(col), symbols[col]);
        }
        output.setRowIds(rowIdOffset, -1).mapIndexed(runRows.getAddress());
        output.setRowCount(count);
    }

    private void appendColumn(CoveringRowCursor cursor, int include, int symbolKey, int type, int first, int count, boolean backward, ColumnBuffer buffer) {
        if (include == -1) {
            Vect.setMemoryInt(buffer.appendFixedRows(count), symbolKey, count);
            return;
        }
        final int tag = ColumnType.tagOf(type);
        if (!ColumnType.isVarSize(type)) {
            if (bindFixed(cursor, include, type, backward, fixed, null)) {
                buffer.appendColumn(fixed, first, first + count);
            } else {
                final long dst = buffer.appendFixedRows(count);
                for (int i = 0; i < count; i++) {
                    cursor.positionInRun(first + i);
                    if (!CoveredColumnDecoder.writeFixedWidthCovered(dst, i, tag, cursor, include)) {
                        throw new AssertionError(ColumnType.nameOf(type));
                    }
                }
            }
            return;
        }
        for (int i = 0; i < count; i++) {
            cursor.positionInRun(first + i);
            switch (tag) {
                case ColumnType.STRING, ColumnType.ARRAY_STRING -> buffer.appendStr(cursor.getCoveredStrA(include));
                case ColumnType.VARCHAR -> buffer.appendVarchar(cursor.getCoveredVarcharA(include));
                case ColumnType.ARRAY -> {
                    final ArrayView value = cursor.getCoveredArray(include, type);
                    buffer.appendArray(value == null ? ArrayConstant.NULL : value);
                }
                case ColumnType.BINARY -> buffer.appendBinary(cursor.getCoveredBin(include));
                default -> throw new AssertionError(ColumnType.nameOf(type));
            }
        }
    }

    private boolean bindFixed(CoveringRowCursor cursor, int include, int type, boolean backward, ColumnView column, SymbolTable symbolTable) {
        final long address = cursor.getFixedRunAddress(include, type);
        if (address == 0) {
            return false;
        }
        final int count = (int) runRows.size();
        column.of(ColumnView.LAYOUT_FIXED, address, (long) count << ColumnType.pow2SizeOf(type), 0, 0, symbolTable);
        column.mapIdentity(backward ? count - 1 : 0, backward ? -1 : 1);
        return true;
    }

    void clear() {
        positions.clear();
    }

    void open(ObjList<SymbolTable> symbolTables, MemoryTracker memoryTracker) {
        runRows.setMemoryTracker(memoryTracker);
        positions.setMemoryTracker(memoryTracker);
        positions.reopen();
        for (int i = 0; i < mapping.length; i++) {
            symbols[i] = symbolTables.getQuick(i);
        }
    }

    void order(DirectIntList rows, boolean hasMultipleKeys, boolean isBackward) {
        rows.clear();
        if (positions.size() == 0) {
            return;
        }
        if (hasMultipleKeys) {
            positions.sortAsUnsigned();
        }
        order = values.getIntList(0);
        order.clear();
        for (int i = 0, n = (int) positions.size(); i < n; i++) {
            final long position = positions.get(isBackward ? n - 1 - i : i);
            rows.add(Numbers.decodeHighInt(position));
            order.add(Numbers.decodeLowInt(position));
        }
    }

    /**
     * Publishes rows {@code [row, row + rowCount)} of the morsel to {@code output}: views of the values and of their
     * order, which {@code owner}, the morsel's storage, holds.
     */
    void publish(BatchView output, int row, int rowCount, BufferOwner owner) {
        final long selection = order.getAddress() + (long) row * Integer.BYTES;
        for (int i = 0; i < mapping.length; i++) {
            final ColumnView column = output.getColumn(i);
            values.getBuffer(i, metadata.getColumnType(i)).publish(column, symbols[i]);
            column.setDataOwner(column.getLayout() == ColumnView.LAYOUT_ABSENT ? null : owner);
            column.mapIndexed(selection, owner);
        }
        output.setRowCount(rowCount);
    }

    void release() {
        values = null;
        Misc.free(positions);
        Misc.free(runRows);
        Arrays.fill(symbols, null);
    }
}
