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

import io.questdb.griffin.batch.BatchView;
import io.questdb.griffin.batch.ColumnBuffer;
import io.questdb.griffin.batch.ExecutionMemory;
import io.questdb.griffin.batch.KeptBlock;
import io.questdb.griffin.batch.ProgressWait;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.batch.kernel.NativeDateLocales;
import io.questdb.griffin.batch.kernel.NativeExpressions;
import io.questdb.griffin.batch.kernel.NativeSampleBy;
import io.questdb.griffin.batch.kernel.NativeStreamGroups;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.Unsafe;
import org.jetbrains.annotations.Nullable;

import static io.questdb.griffin.batch.expr.NativeExpressionLowering.valueType;

/**
 * The buckets of the rows that one driver reads for a SAMPLE BY, see {@link NativeSampleBy}: the {@link StreamGroupBy}
 * has them as its key where the rows arrive in the order of their timestamps, and a {@link BatchSampleByBucket} writes
 * them beside others. The first row with a timestamp anchors the grid: the first one of all drivers, see
 * {@link FirstObservation}, or the first of the driver where any of them leads to the same grid.
 */
final class SampleByBuckets implements StreamKey, ExecutionMemory.Kept {
    // describes the timestamps of a batch
    private final KeptBlock column;
    private final GridDescription description;
    // the first observation of all drivers, or null for one driver, and for a grid that no row anchors
    private final @Nullable FirstObservation first;
    private final @Nullable ProgressWait firstWait;
    private final SampleByGrid grid;
    private final boolean isFilled;
    private final boolean isOpenWaiting;
    private final boolean isStrict;
    private final @Nullable ExecutionMemory memory;
    private final int timestampIndex;
    private final int timestampType;
    private long columnAddress;
    private boolean hasGrid;
    // whether the sampler needs a native renew before reuse (e.g. reopened without ExecutionMemory#end)
    private boolean isDirty;
    private boolean isKept;
    private int morsel;
    // whether this execution synchronizes its first observation across drivers via {@code first}
    private boolean needsFirst;
    private long sampler;

    /**
     * The buckets of {@code grid}, which this takes, for the timestamps in column {@code timestampIndex} of the rows, of
     * {@code timestampType}. {@code isStrict}: rows out of order fail. {@code isFilled}: a FILL follows this SAMPLE BY,
     * so leading NULL timestamps and timestamps whose floored bucket starts below the representable range fail.
     * {@code isOpenWaiting}: one of the functions of the grid can wait for WAL progress as it opens.
     */
    SampleByBuckets(SampleByGrid grid, int timestampIndex, int timestampType, boolean isStrict, boolean isFilled, boolean isOpenWaiting,
                    @Nullable FirstObservation first, @Nullable ExecutionMemory memory) {
        this.grid = grid;
        this.timestampIndex = timestampIndex;
        this.timestampType = timestampType;
        this.isStrict = isStrict;
        this.isFilled = isFilled;
        this.isOpenWaiting = isOpenWaiting;
        this.first = first;
        this.firstWait = first != null ? first.newWait() : null;
        this.memory = memory;
        this.column = new KeptBlock(memory);
        this.description = grid.newDescription(memory);
    }

    @Override
    public void attachTo(long driver) {
        NativeStreamGroups.sampleKey(driver, sampler);
    }

    @Override
    public void close() {
        Throwable failure = release(null);
        try {
            destroy();
        } catch (Throwable th) {
            failure = Misc.foldCleanupFailure(failure, th);
        }
        failure = Misc.freeBestEffort(failure, column);
        failure = Misc.freeBestEffort(failure, description);
        CairoException.rethrowCleanupFailure(Misc.freeBestEffort(failure, grid));
    }

    @Override
    public void destroy() {
        if (sampler != 0) {
            NativeSampleBy.destroy(sampler);
            sampler = 0;
            if (isKept) {
                isKept = false;
                memory.remove(this);
            }
        }
        isDirty = false;
    }

    @Override
    public void endMorsel() {
        if (needsFirst && !hasGrid) {
            first.pass(morsel);
        }
    }

    @Override
    public void open(SymbolTableSource input, SqlExecutionContext executionContext) throws SqlException {
        needsFirst = false;
        grid.open(input, executionContext);
        needsFirst = first != null && !first.isAlone() && grid.isFirstObservationAligned();
        if (needsFirst) {
            first.open();
            firstWait.of(executionContext);
        }
        NativeDateLocales.register();
        hasGrid = false;
        final MemoryTracker memoryTracker = executionContext.getMemoryTracker();
        description.open(memoryTracker);
        try {
            columnAddress = column.get(NativeExpressions.COLUMN_DESC_SIZE, memoryTracker);
            if (sampler == 0) {
                sampler = NativeSampleBy.create(valueType(timestampType), isStrict, isFilled,
                        ExecutionMemory.allocator(memory, MemoryTag.NATIVE_DEFAULT, memoryTracker));
                if (memory != null) {
                    memory.add(this);
                    isKept = true;
                }
            } else if (isDirty) {
                NativeSampleBy.renew(sampler, 0);
            }
            isDirty = true;
        } catch (Throwable th) {
            columnAddress = 0;
            column.release();
            description.release();
            throw th;
        }
    }

    @Override
    public void openMorsel(int ordinal) {
        morsel = ordinal;
    }

    @Override
    public void prepare(BatchView input) {
        if (hasGrid) {
            return;
        }
        if (needsFirst) {
            final long seeded = first.peek();
            if (seeded != Numbers.LONG_NULL) {
                grid.anchor(seeded);
                NativeSampleBy.layGrid(sampler, grid.describeRows(description));
                hasGrid = true;
                return;
            }
        }
        if (!NativeSampleBy.hasFirstInstant(sampler, describe(input), input.getRowCount(), description.getFirstAddress())) {
            return;
        }
        final long own = Unsafe.getLong(description.getFirstAddress());
        grid.anchor(needsFirst ? first.find(morsel, own, firstWait) : own);
        NativeSampleBy.layGrid(sampler, grid.describeRows(description));
        hasGrid = true;
    }

    @Override
    public @Nullable Throwable release(@Nullable Throwable failure) {
        if (memory == null || failure != null) {
            destroy();
        }
        columnAddress = 0;
        column.release();
        description.release();
        failure = grid.release(failure);
        if (needsFirst) {
            needsFirst = false;
            first.release();
        }
        return Misc.freeBestEffort(failure, firstWait);
    }

    @Override
    public void renew() {
        if (sampler != 0) {
            NativeSampleBy.renew(sampler, memory.getExcessBytes());
            isDirty = false;
        }
    }

    @Override
    public boolean waitsAtOpen() {
        return isOpenWaiting;
    }

    /**
     * Writes the bucket of each row of {@code input}, the next ones, to {@code buckets}, or throws the error of the first
     * row whose timestamp has one.
     */
    void write(BatchView input, ColumnBuffer buckets) {
        prepare(input);
        final int rowCount = input.getRowCount();
        final long failure = NativeSampleBy.push(sampler, describe(input), rowCount, buckets.appendFixedRows(rowCount));
        if (failure != 0) {
            throw NativeExpressions.cellError(failure);
        }
    }

    private long describe(BatchView input) {
        input.getColumn(timestampIndex).describe(columnAddress, valueType(timestampType));
        return columnAddress;
    }
}
