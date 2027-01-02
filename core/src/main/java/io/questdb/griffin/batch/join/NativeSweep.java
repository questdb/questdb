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

package io.questdb.griffin.batch.join;

import io.questdb.griffin.batch.BatchView;
import io.questdb.griffin.batch.ExecutionMemory;
import io.questdb.griffin.batch.KeptRecords;
import io.questdb.griffin.batch.NativeBatch;
import io.questdb.griffin.batch.NativeOutputs;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.batch.kernel.NativeColumns;
import io.questdb.griffin.batch.kernel.NativeRowBatch;
import io.questdb.griffin.batch.kernel.NativeSweepJoins;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Unsafe;
import org.jetbrains.annotations.Nullable;

/**
 * What the joins of {@link NativeSweepJoins} share: the description of both sides, the batches of each, and the columns
 * of their output, those of the left side and then those of the right one.
 */
final class NativeSweep implements QuietCloseable, SymbolTableSource {
    // the description of the sides, and what it points at
    private long address;
    private final NativeBatch left;
    private final JoinedColumns leftOutput;
    // the values of the RECORD columns of each side, or null when it has none
    private final @Nullable KeptRecords leftRecords;
    private final NativeBatch right;
    private final JoinedColumns rightOutput;
    private final @Nullable KeptRecords rightRecords;
    private final long size;

    /**
     * The sweep over {@code left} and {@code right} by {@code keys}. {@code memory}: that of the descriptions of the rows,
     * which stay for the next execution then, or null.
     */
    NativeSweep(SweepSide left, SweepSide right, JoinKeyColumns keys, @Nullable ExecutionMemory memory) {
        this(left, right, keys, memory, false, false, false);
    }

    NativeSweep(
            SweepSide left,
            SweepSide right,
            JoinKeyColumns keys,
            @Nullable ExecutionMemory memory,
            boolean isLeftNullExtended,
            boolean isRightNullExtended,
            boolean isRightKeyWrappedFromLeft
    ) {
        this.left = new NativeBatch(left.metadata(), memory);
        this.right = new NativeBatch(right.metadata(), memory);
        this.leftOutput = new JoinedColumns(left.metadata(), left.outputColumns(), isLeftNullExtended);
        this.rightOutput = isRightKeyWrappedFromLeft
                ? new JoinedColumns(right.metadata(), right.outputColumns(), isRightNullExtended, keys, left.metadata())
                : new JoinedColumns(right.metadata(), right.outputColumns(), isRightNullExtended);
        this.leftRecords = KeptRecords.of(left.metadata());
        this.rightRecords = KeptRecords.of(right.metadata());
        final int leftCount = left.outputColumns().size();
        final int rightCount = right.outputColumns().size();
        this.size = NativeSweepJoins.SWEEP_SIZE + keys.byteSize() + NativeColumns.columnsSize(leftCount + rightCount);
        this.address = Unsafe.malloc(size, MemoryTag.NATIVE_DEFAULT);
        final long keyAddress = address + NativeSweepJoins.SWEEP_SIZE;
        final long leftAddress = keyAddress + keys.byteSize();
        final long rightAddress = leftAddress + NativeColumns.columnsSize(leftCount);
        keys.write(keyAddress);
        NativeColumns.putValueColumns(leftAddress, left.metadata(), left.outputColumns());
        NativeColumns.putValueColumns(rightAddress, right.metadata(), right.outputColumns());
        Unsafe.putLong(address + NativeSweepJoins.SWEEP_KEYS_OFFSET, keyAddress);
        Unsafe.putLong(address + NativeSweepJoins.SWEEP_KEY_COUNT_OFFSET, keys.size());
        Unsafe.putLong(address + NativeSweepJoins.SWEEP_LEFT_OFFSET, leftAddress);
        Unsafe.putLong(address + NativeSweepJoins.SWEEP_LEFT_COUNT_OFFSET, leftCount);
        Unsafe.putLong(address + NativeSweepJoins.SWEEP_RIGHT_OFFSET, rightAddress);
        Unsafe.putLong(address + NativeSweepJoins.SWEEP_RIGHT_COUNT_OFFSET, rightCount);
        NativeColumns.putValueColumn(address + NativeSweepJoins.SWEEP_LEFT_TIME_OFFSET, left.metadata(), left.timeColumn());
        NativeColumns.putValueColumn(address + NativeSweepJoins.SWEEP_RIGHT_TIME_OFFSET, right.metadata(), right.timeColumn());
    }

    @Override
    public void close() {
        Throwable failure = Misc.freeBestEffort(null, left);
        failure = Misc.freeBestEffort(failure, right);
        if (address != 0) {
            address = Unsafe.free(address, size, MemoryTag.NATIVE_DEFAULT);
        }
        CairoException.rethrowCleanupFailure(failure);
    }

    @Override
    public SymbolTable getSymbolTable(int columnIndex) {
        final int leftCount = leftOutput.getColumnCount();
        return columnIndex < leftCount ? leftOutput.getSymbolTable(columnIndex) : rightOutput.getSymbolTable(columnIndex - leftCount);
    }

    @Override
    public SymbolTable newSymbolTable(int columnIndex) {
        final int leftCount = leftOutput.getColumnCount();
        return columnIndex < leftCount ? leftOutput.newSymbolTable(columnIndex) : rightOutput.newSymbolTable(columnIndex - leftCount);
    }

    /**
     * Describes the rows of {@code batch}, a batch of the left side, from {@code rowLo} on, see {@link NativeBatch#describe}.
     */
    long describeLeft(BatchView batch, int rowLo) {
        return left.describe(batch, rowLo);
    }

    /**
     * Describes the rows of {@code batch}, a batch of the left or the right side, for a kernel that keeps them, see
     * {@link NativeBatch#describeKept}.
     */
    long describeKept(boolean isRight, BatchView batch, boolean retainsPages) {
        return isRight ? right.describeKept(batch, retainsPages, rightRecords) : left.describeKept(batch, retainsPages, leftRecords);
    }

    /**
     * The address of the {@link NativeSweepJoins#SWEEP_SIZE}-byte description.
     */
    long getAddress() {
        return address;
    }

    /**
     * The number of the columns that a batch of a side has.
     */
    int getColumnCount(boolean isRight) {
        return (isRight ? right : left).getColumnCount();
    }

    /**
     * See {@link NativeBatch#getLasting}, for a batch of a side.
     */
    long getLasting(boolean isRight) {
        return (isRight ? right : left).getLasting();
    }

    int getOutputColumnCount() {
        return leftOutput.getColumnCount() + rightOutput.getColumnCount();
    }

    /**
     * Opens the batches for an execution, before its inputs open.
     */
    void open(@Nullable MemoryTracker tracker) {
        left.open(tracker);
        right.open(tracker);
        if (leftRecords != null) {
            leftRecords.open(tracker);
        }
        if (rightRecords != null) {
            rightRecords.open(tracker);
        }
    }

    /**
     * Takes the symbol tables of the inputs, which are open.
     */
    void openSymbols(SymbolTableSource leftSymbols, SymbolTableSource rightSymbols) {
        openSymbols(leftSymbols, null, rightSymbols, null);
    }

    /**
     * Takes the symbol tables of the open inputs, optionally overriding {@link KeptRecords} for sides whose
     * {@code RECORD} columns are backed by an externally collected {@code SpliceStore}.
     */
    void openSymbols(
            SymbolTableSource leftSymbols,
            @Nullable KeptRecords leftRecs,
            SymbolTableSource rightSymbols,
            @Nullable KeptRecords rightRecs
    ) {
        leftOutput.open(leftSymbols, leftRecs != null ? leftRecs : leftRecords);
        rightOutput.open(rightSymbols, rightRecs != null ? rightRecs : rightRecords, leftSymbols);
    }

    void remapRightWrappedKeys(BatchView leftBatch, int leftRowOffset, BatchView output, int rowCount) {
        rightOutput.remapWrappedKeys(leftBatch, leftRowOffset, output, leftOutput.getColumnCount(), rowCount);
    }

    /**
     * Makes the rows that a kernel wrote to {@code rows} those of {@code batch}: the columns of both sides.
     */
    void publish(NativeOutputs rows, BatchView batch) {
        leftOutput.publish(rows, 0, batch, 0);
        publishRight(rows, leftOutput.getColumnCount(), batch);
    }

    /**
     * Makes the columns of the right side, which {@code rows} have from {@code firstColumn} on, those of {@code batch},
     * behind the ones of the left side.
     */
    void publishRight(NativeOutputs rows, int firstColumn, BatchView batch) {
        rightOutput.publish(rows, firstColumn, batch, leftOutput.getColumnCount());
        batch.setRowCount(NativeRowBatch.rowCount(rows.getAddress()));
    }

    @Nullable Throwable release(@Nullable Throwable failure) {
        failure = rightOutput.release(leftOutput.release(failure));
        failure = leftRecords != null ? leftRecords.release(failure) : failure;
        failure = rightRecords != null ? rightRecords.release(failure) : failure;
        return right.release(left.release(failure));
    }
}
