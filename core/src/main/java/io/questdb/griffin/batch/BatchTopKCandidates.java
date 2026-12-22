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

import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.LimitBounds;
import io.questdb.std.DirectLongList;
import io.questdb.std.IntHashSet;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.Unsafe;
import io.questdb.std.Vect;
import org.jetbrains.annotations.Nullable;

/** Keeps a driver's best keys and passes each batch's surviving rows to the ordered gather in input order. */
final class BatchTopKCandidates implements BatchOperator {
    static final BatchTraits TRAITS = BatchTraits.subsetRows().selection();
    private final int columnCount;
    private final DirectLongList entries = new DirectLongList(0, MemoryTag.NATIVE_DEFAULT, true);
    private final int keyColumn;
    private final long keyMask;
    // the keys are INTs or LONGs
    private final int keyShift;
    private final LongList mappingKeys = new LongList();
    private LimitBounds.Values bounds;
    private boolean useSourceRowId;
    private SymbolTableSource input;

    BatchTopKCandidates(int columnCount, int keyColumn, int keyType, boolean descending) {
        this.columnCount = columnCount;
        this.keyColumn = keyColumn;
        this.keyShift = ColumnType.pow2SizeOf(keyType);
        this.keyMask = descending ? Long.MAX_VALUE : Long.MIN_VALUE;
    }

    /**
     * Whether the candidates drop rows for a sort that keeps {@code limit} rows, see {@link LimitBounds.Values#getLimit}:
     * they keep at most a batch of rows, and pass every row on otherwise.
     */
    static boolean dropsRows(long limit) {
        return limit > 0 && limit <= BatchRuntime.BATCH_ROW_COUNT;
    }

    @Override
    public void close() {
        CairoException.rethrowCleanupFailure(release(null));
    }

    @Override
    public Progress execute(BatchView input, BatchView output) {
        final long limit = bounds.getLimit();
        final int rowCount = input.getRowCount();
        if (!dropsRows(limit)) {
            output.passRows(input);
            for (int i = 0; i < columnCount; i++) {
                output.getColumn(i).copyFrom(input.getColumn(i));
            }
            return Progress.NEED_INPUT;
        }
        final boolean first = bounds.isFirstN();
        final int words = useSourceRowId ? 3 : 2;
        final int bytes = words * Long.BYTES;
        final long previous = entries.size() / words;
        final boolean full = previous == limit;
        final long boundaryIndex = first ? words * (limit - 1) : 0;
        final long boundary = full ? entries.get(boundaryIndex) : 0;
        final long boundaryRow = full && useSourceRowId ? entries.get(boundaryIndex + 1) : 0;
        entries.ensureCapacity((long) rowCount * words);
        final ColumnView keys = input.getColumn(keyColumn);
        final long flatKeys = keys.contiguousAddress(keyShift);
        for (int i = 0; i < rowCount; i++) {
            final long key = readKey(flatKeys != 0 ? flatKeys + ((long) i << keyShift) : keys.fixedAddress(i, keyShift)) ^ keyMask;
            final long rowId = useSourceRowId ? input.getRowId(i) : 0;
            if (full) {
                int cmp = Long.compareUnsigned(key, boundary);
                if (cmp == 0 && useSourceRowId) {
                    cmp = Long.compareUnsigned(rowId, boundaryRow);
                }
                if (first ? cmp >= 0 : cmp < 0) {
                    continue;
                }
            }
            entries.add(key);
            if (useSourceRowId) {
                entries.add(rowId);
            }
            entries.add(i + 1);
        }
        final long count = entries.size() / words;
        if (count == previous) {
            output.setRowCount(0);
            return Progress.NEED_INPUT;
        }
        final long base = entries.getAddress();
        Vect.sortEncodedEntries(base, count, words - 1, Long.MAX_VALUE, 0, 0);
        final long kept = Math.min(count, limit);
        if (!first && kept < count) {
            Vect.memmove(base, base + (count - kept) * bytes, kept * bytes);
        }
        entries.setPos(kept * words);
        final BatchMapping selection = output.getIntList(0);
        if (selection.getCapacity() < rowCount) {
            selection.setCapacity(rowCount);
        }
        selection.setPos(rowCount);
        selection.zero(0);
        for (long slot = base + bytes - Long.BYTES, hi = slot + kept * bytes; slot < hi; slot += bytes) {
            final long index = Unsafe.getLong(slot);
            if (index > 0) {
                selection.set(index - 1, 1);
                // Previously seen rows precede every slot in the next batch.
                Unsafe.putLong(slot, 0);
            }
        }
        int selected = 0;
        for (int i = 0; i < rowCount; i++) {
            if (selection.get(i) != 0) {
                selection.set(selected++, i);
            }
        }
        selection.setPos(selected);
        BatchFilter.select(input, selection, output, mappingKeys);
        return Progress.NEED_INPUT;
    }

    @Override
    public Progress finish(BatchView output) {
        output.setRowCount(0);
        return Progress.FINISHED;
    }

    /**
     * The sort that reads the candidates reads their key, so choosing them reads no other column.
     */
    @Override
    public boolean addSelectionColumns(IntHashSet columns) {
        return true;
    }

    @Override
    public int getColumnCount() {
        return columnCount;
    }

    @Override
    public BatchTraits traits() {
        return TRAITS;
    }

    @Override
    public SymbolTable getSymbolTable(int columnIndex) {
        return input.getSymbolTable(columnIndex);
    }

    @Override
    public SymbolTable newSymbolTable(int columnIndex) {
        return input.newSymbolTable(columnIndex);
    }

    @Override
    public void beginOpen(SymbolTableSource input, long inputSize, BatchOpen open) {
        final SqlExecutionContext context = open.getExecutionContext();
        this.input = input;
        entries.setMemoryTracker(context.getMemoryTracker());
    }

    @Override
    public @Nullable Throwable release(@Nullable Throwable failure) {
        try {
            entries.close();
            input = null;
            return failure;
        } catch (Throwable th) {
            return Misc.foldCleanupFailure(failure, th);
        }
    }

    /** The key at {@code address}, or the NULL of an absent column for 0. */
    private long readKey(long address) {
        if (keyShift == 2) {
            return address != 0 ? Unsafe.getInt(address) : Numbers.INT_NULL;
        }
        return address != 0 ? Unsafe.getLong(address) : Numbers.LONG_NULL;
    }

    void setBounds(LimitBounds.Values bounds, boolean useSourceRowId) {
        this.bounds = bounds;
        this.useSourceRowId = useSourceRowId;
    }
}
