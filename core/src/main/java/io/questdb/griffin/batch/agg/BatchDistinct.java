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

package io.questdb.griffin.batch.agg;

import io.questdb.griffin.batch.BatchMapping;
import io.questdb.griffin.batch.BatchOpen;
import io.questdb.griffin.batch.BatchOperator;
import io.questdb.griffin.batch.BatchTraits;
import io.questdb.griffin.batch.BatchView;
import io.questdb.griffin.batch.DriverSegment;
import io.questdb.griffin.batch.ExecutionMemory;
import io.questdb.griffin.batch.NativeBatch;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.batch.kernel.NativeColumns;
import io.questdb.griffin.batch.kernel.NativeDistinct;
import io.questdb.griffin.batch.kernel.NativeExpressions;
import io.questdb.std.IntList;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.Unsafe;
import org.jetbrains.annotations.Nullable;

/**
 * Passes the first row of each tuple on as it reads it, in the order of its input: the DISTINCT of rows that keep their
 * order, and the GROUP BY without aggregates under a LIMIT, which any groups serve and which reads no more input than it
 * needs. Tuples compare by value, and NULLs are equal. The kernel finds the rows, see {@link NativeDistinct}.
 * <p>
 * Each driver of a segment may have one, for a consumer with another one: a tuple reaches it once from each driver at most.
 */
final class BatchDistinct implements BatchOperator {
    private final NativeBatch batches;
    // the input columns of the tuples, those of the output
    private final IntList columns;
    private final GroupLimit limit;
    private final LongList mappingKeys = new LongList();
    private final RecordMetadata metadata;
    private final @Nullable DriverSegment segment;
    private final BatchTraits traits;
    private long distinct;
    private SymbolTableSource input;
    private boolean isBypassed;
    private boolean isDistinctChecked;
    private @Nullable MemoryTracker tracker;
    private long tupleCount;

    /**
     * {@code columns}: the columns of a tuple in rows of {@code metadata}. Takes {@code limit}, how many tuples the
     * consumer reads. {@code memory}: that of the descriptions of the rows, which stay for the next execution then, or null.
     */
    BatchDistinct(RecordMetadata metadata, IntList columns, GroupLimit limit, BatchTraits traits, @Nullable ExecutionMemory memory) {
        this(metadata, columns, limit, traits, null, memory);
    }

    BatchDistinct(RecordMetadata metadata, IntList columns, GroupLimit limit, BatchTraits traits, @Nullable DriverSegment segment,
                  @Nullable ExecutionMemory memory) {
        this.metadata = metadata;
        this.columns = columns;
        this.limit = limit;
        this.segment = segment;
        this.traits = traits;
        this.batches = new NativeBatch(metadata, memory);
    }

    /**
     * What the operator declares over tuples of {@code columns}. With {@code hasEarlyEnd} it ends its input at the LIMIT;
     * a driver of a segment ends that of all drivers, see {@link #hasEnoughInput}.
     */
    static BatchTraits traits(IntList columns, boolean hasEarlyEnd) {
        return BatchTraits.subsetRows().selection().inputColumns(columns).rowBytes(Integer.BYTES).demandTransparent().earlyEnd(hasEarlyEnd);
    }

    @Override
    public void beginOpen(SymbolTableSource input, long inputSize, BatchOpen open) throws SqlException {
        this.input = input;
        limit.open(input, open.getExecutionContext());
        tupleCount = 0;
        isBypassed = false;
        isDistinctChecked = false;
        tracker = open.getExecutionContext().getMemoryTracker();
        if (segment == null) {
            openDistinct();
        }
    }

    private void openDistinct() {
        isDistinctChecked = true;
        batches.open(tracker);
        final long size = NativeColumns.columnsSize(columns.size());
        final long keys = Unsafe.malloc(size, MemoryTag.NATIVE_DEFAULT);
        try {
            int keyCount = 0;
            for (int i = 0, n = columns.size(); i < n; i++) {
                final int type = metadata.getColumnType(columns.getQuick(i));
                // a column of type NULL tells no rows apart
                if (!ColumnType.isNull(type)) {
                    NativeColumns.putColumn(keys + (long) keyCount++ * NativeColumns.COLUMN_SIZE, columns.getQuick(i), type);
                }
            }
            distinct = NativeDistinct.create(keys, keyCount, limit.getGroupCount(),
                    Unsafe.getNativeAllocator(MemoryTag.NATIVE_GROUP_BY_FUNCTION, tracker));
        } finally {
            Unsafe.free(keys, size, MemoryTag.NATIVE_DEFAULT);
        }
    }

    @Override
    public boolean canEndInput() {
        return limit.exists();
    }

    @Override
    public void close() {
        CairoException.rethrowCleanupFailure(Misc.freeBestEffort(Misc.freeBestEffort(release(null), batches), limit));
    }

    /**
     * Each tuple that the consumer or the LIMIT still reads takes a row of the input at least.
     */
    @Override
    public long demand(long outputRows) {
        return Math.min(outputRows, limit.remaining(tupleCount));
    }

    @Override
    public Progress execute(BatchView input, BatchView output) {
        if (!isDistinctChecked) {
            if (segment != null && segment.getActiveDriverCount() <= 1) {
                isDistinctChecked = true;
                isBypassed = true;
            } else {
                openDistinct();
            }
        }
        if (isBypassed) {
            final int rowCount = input.getRowCount();
            for (int i = 0, n = columns.size(); i < n; i++) {
                output.getColumn(i).copyFrom(input.getColumn(columns.getQuick(i)));
            }
            output.passRows(input);
            tupleCount += rowCount;
            return traits.hasEarlyEnd() && limit.isReached(tupleCount) ? Progress.INPUT_DONE : Progress.NEED_INPUT;
        }
        final BatchMapping selection = output.getIntList(0);
        final int rowCount = input.getRowCount();
        if (selection.getCapacity() < rowCount) {
            selection.setCapacity(rowCount);
        }
        selection.setPos(NativeDistinct.push(distinct, batches.describe(input, 0), batches.getColumnCount(), rowCount, selection.getAddress()));
        final long failure = NativeDistinct.failure(distinct);
        if (failure != 0) {
            throw NativeExpressions.cellError(failure);
        }
        tupleCount += selection.size();
        BatchView.select(input, selection, output, mappingKeys, columns);
        return traits.hasEarlyEnd() && limit.isReached(tupleCount) ? Progress.INPUT_DONE : Progress.NEED_INPUT;
    }

    @Override
    public Progress finish(BatchView output) {
        output.setRowCount(0);
        return Progress.FINISHED;
    }

    @Override
    public int getColumnCount() {
        return columns.size();
    }

    @Override
    public SymbolTable getSymbolTable(int columnIndex) {
        return input.getSymbolTable(columns.getQuick(columnIndex));
    }

    @Override
    public boolean hasEnoughInput() {
        return limit.isReached(tupleCount);
    }

    @Override
    public SymbolTable newSymbolTable(int columnIndex) {
        return input.newSymbolTable(columns.getQuick(columnIndex));
    }

    @Override
    public @Nullable Throwable release(@Nullable Throwable failure) {
        if (distinct != 0) {
            NativeDistinct.destroy(distinct);
            distinct = 0;
        }
        isBypassed = false;
        isDistinctChecked = false;
        tracker = null;
        mappingKeys.clear();
        input = null;
        return batches.release(failure);
    }

    @Override
    public BatchTraits traits() {
        return traits;
    }
}
