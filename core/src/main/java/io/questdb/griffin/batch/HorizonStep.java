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
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.table.HorizonTimestampIterator;
import io.questdb.std.DirectLongList;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.Vect;
import org.jetbrains.annotations.Nullable;


/**
 * The ordered sweep of a HORIZON JOIN over the horizons of its master rows. The owner adds master rows to the window of
 * the sweep, see {@link #isAddedToWindow}, and begins a step over the window, see {@link #beginStep}. A step matches, in
 * ascending order, the horizons of the window that the horizons of later master rows cannot precede, see
 * {@link #matchMore()}; the rows whose horizons all matched are then complete and emit in master row and offset order,
 * see {@link #emit}. The rows that are not complete stay in the window, and the next step resumes the sweep at their
 * next horizon, so the inputs see ascending horizons across steps and keep what their searches found. A window of as
 * many rows as the match buffers fit, or of the offset span of its first row when an input keeps a window of slave rows,
 * takes no further row: when none of its rows would complete, its step matches all of their horizons, and the next step
 * starts the sweep over, see {@link BatchHorizonJoin.Input#prepare}. The window copies its master rows, so that it can
 * span the master batches of its owner, see {@link #addRows}. When the batches it emits outlive the calls that emit them,
 * they read the rows of the owner's input batch in place, and only the rows the window carries from earlier batches from
 * its copies, which a pool then holds.
 */
abstract class HorizonStep implements SymbolTableSource {
    private static final int STEP_HORIZON_COUNT = 32 * BatchRuntime.BATCH_ROW_COUNT;
    final int columnCount;
    final int masterColumnCount;
    final long[] offsets;
    final ObjList<? extends BatchHorizonJoin.Input> slaves;
    // the sweep's next horizon at each offset that has one at or below the bound, a heap by horizon
    private final long[] heapHorizons;
    private final int[] heapOffsets;
    private final boolean isSpanBounded;
    private final LongList mappingKeys = new LongList();
    private final BatchCopier masterCopier;
    private final BatchRecord masterRecord = new BatchRecord();
    private final int masterTimestampIndex;
    // per offset, the next row of the window whose horizon at the offset the sweep has not matched
    private final int[] offsetRows;
    private final long span;
    private final int stepRowCount;
    private final int timestampType;
    // the timestamps of the master rows of the window, from the rows the steps emitted on
    private final DirectLongList timestamps = new DirectLongList(BatchRuntime.BATCH_ROW_COUNT, MemoryTag.NATIVE_DEFAULT, true);
    // the pool of the buffers of the window's copies when the batches the steps emit outlive their calls, or null
    private final @Nullable BufferPool windowPool;
    SqlExecutionCircuitBreaker circuitBreaker;
    // the step matches the horizons at or below it
    private long bound;
    // the rows of the window whose horizons all matched, once the sweep of the step ended
    private int completeRows;
    // the lowest horizon of a row of the window the step has not emitted
    private long cut;
    // the horizons of the window the steps emitted
    private int emitted;
    private long firstHorizon;
    private int heapSize;
    // the horizon the inputs match, its row of the window and its offset
    private long horizon;
    private int horizonOffset;
    private int horizonRow;
    // the owner's input batch, whose row is the window's row plus inputRowShift from window row inputWindowLo on, which
    // the batches the steps emit read in place, or null while the window's rows are all copies, see addRows()
    private @Nullable BatchView inputBatch;
    private int inputRowShift;
    private int inputWindowLo;
    // the window refused a master row, at refusedTimestamp, since the last step began
    private boolean isFull;
    private boolean isMatching;
    // whether a batch the steps emitted reads the copies of the window, which the window then leaves to it
    private boolean isWindowRead;
    private long lastHorizon;
    private SymbolTableSource master;
    private int nextSlave;
    private int preparedSlaveCount;
    private long refusedTimestamp;
    // the copies the rows of the window move to once the emitted rows before them outnumber them, see compactWindow
    private BatchView spareRows;
    // the copies of the master rows of the window, from the rows the steps emitted on
    private BatchView windowRows;

    /**
     * The sweep over {@code slaves} of the horizons at {@code offsets} of master rows of {@code masterMetadata}, whose
     * window copies the master rows into buffers of {@code windowPool} when the batches the steps emit outlive the
     * calls that emit them, or into buffers of its own when null.
     */
    HorizonStep(RecordMetadata masterMetadata, LongList offsets, ObjList<? extends BatchHorizonJoin.Input> slaves, @Nullable BufferPool windowPool) {
        this.slaves = slaves;
        this.windowPool = windowPool;
        this.masterColumnCount = masterMetadata.getColumnCount();
        this.masterTimestampIndex = masterMetadata.getTimestampIndex();
        this.timestampType = masterMetadata.getColumnType(masterTimestampIndex);
        final int offsetCount = offsets.size();
        this.offsets = new long[offsetCount];
        for (int i = 0; i < offsetCount; i++) {
            this.offsets[i] = offsets.getQuick(i);
        }
        this.span = this.offsets[offsetCount - 1] - this.offsets[0];
        this.stepRowCount = (int) Math.max(1, STEP_HORIZON_COUNT / ((long) offsetCount * slaves.size()));
        this.heapHorizons = new long[offsetCount];
        this.heapOffsets = new int[offsetCount];
        this.offsetRows = new int[offsetCount];
        int columns = masterColumnCount + 2;
        boolean isWindowed = false;
        for (int i = 0, n = slaves.size(); i < n; i++) {
            final BatchHorizonJoin.Input slave = slaves.getQuick(i);
            columns += slave.columnCount;
            isWindowed |= slave.isWindowed();
        }
        this.columnCount = columns;
        this.isSpanBounded = isWindowed;
        this.masterCopier = BatchCopier.forExecution(masterMetadata);
        this.windowRows = newWindowRows();
        this.spareRows = newWindowRows();
    }

    /**
     * Whether the window of a step at {@code offsets} over {@code slaveCount} inputs that look up their matches fills
     * before its first master row completes, for {@code rowCount} master rows spread evenly over the timestamps in
     * {@code [minTimestamp, maxTimestamp]}: the offset span then covers more master rows than the step holds, so each
     * step matches all of its horizons and the next starts the lookups over below them, see {@link #beginStep}. False
     * for a table without rows, whose maximum is below its minimum.
     */
    static boolean isSpanBeyondStep(LongList offsets, int slaveCount, long rowCount, long minTimestamp, long maxTimestamp) {
        if (maxTimestamp < minTimestamp) {
            return false;
        }
        final int offsetCount = offsets.size();
        final double span = (double) offsets.getQuick(offsetCount - 1) - offsets.getQuick(0);
        final double spanRows = Math.min(rowCount, rowCount * (span + 1) / ((double) maxTimestamp - minTimestamp + 1));
        return spanRows * offsetCount * slaveCount > STEP_HORIZON_COUNT;
    }

    @Override
    public SymbolTable getSymbolTable(int columnIndex) {
        if (columnIndex < masterColumnCount) {
            return master.getSymbolTable(columnIndex);
        }
        int index = columnIndex - masterColumnCount - 2;
        for (int i = 0; ; i++) {
            final BatchHorizonJoin.Input slave = slaves.getQuick(i);
            if (index < slave.columnCount) {
                return slave.getSymbolTable(index);
            }
            index -= slave.columnCount;
        }
    }

    @Override
    public SymbolTable newSymbolTable(int columnIndex) {
        if (columnIndex < masterColumnCount) {
            return master.newSymbolTable(columnIndex);
        }
        int index = columnIndex - masterColumnCount - 2;
        for (int i = 0; ; i++) {
            final BatchHorizonJoin.Input slave = slaves.getQuick(i);
            if (index < slave.columnCount) {
                return slave.newSymbolTable(index);
            }
            index -= slave.columnCount;
        }
    }

    /**
     * Adds what the inputs of the open execution keep to {@code sink}, see {@link ExchangeEvidence}.
     */
    public void readEvidence(ExchangeEvidence sink) {
        for (int i = 0, n = slaves.size(); i < n; i++) {
            slaves.getQuick(i).readEvidence(sink);
        }
    }

    void openStep(SymbolTableSource master, BatchOpen open) throws SqlException {
        this.master = master;
        final SqlExecutionContext context = open.getExecutionContext();
        circuitBreaker = context.getCircuitBreaker();
        final MemoryTracker memoryTracker = context.getMemoryTracker();
        timestamps.setMemoryTracker(memoryTracker);
        timestamps.reopen();
        timestamps.clear();
        inputBatch = null;
        isWindowRead = false;
        if (windowPool != null) {
            windowPool.open(memoryTracker);
        }
        windowRows.open(memoryTracker);
        spareRows.open(memoryTracker);
        completeRows = 0;
        emitted = 0;
        isFull = false;
        isMatching = false;
        for (int i = 0; i < offsetRows.length; i++) {
            offsetRows[i] = 0;
        }
        for (int i = 0; i < slaves.size(); i++) {
            final BatchHorizonJoin.Input slave = slaves.getQuick(i);
            open.then(next -> slave.beginOpen(master, next));
        }
    }

    Throwable releaseStep(Throwable failure) {
        for (int i = 0; i < slaves.size(); i++) {
            failure = slaves.getQuick(i).release(failure);
        }
        timestamps.close();
        failure = windowRows.release(failure);
        failure = spareRows.release(failure);
        if (windowPool != null) {
            failure = windowPool.release(failure);
        }
        inputBatch = null;
        master = null;
        return failure;
    }

    Throwable closeStep(Throwable failure) {
        failure = Misc.freeObjListBestEffort(failure, slaves);
        slaves.clear();
        failure = Misc.freeBestEffort(failure, windowRows);
        failure = Misc.freeBestEffort(failure, spareRows);
        return Misc.freeBestEffort(failure, masterRecord);
    }

    /**
     * Adds the rows of {@code batch} from {@code rowLo} on, which {@code record} reads, to the window while it takes
     * them, see {@link #isAddedToWindow}, copying them, and returns the row after the last it took. With a pool, the
     * batches the steps emit read the rows of {@code batch} in place until {@link #endInput()}. A window drops the rows
     * the steps emitted first once they are due, see {@link #isCompactionDue()}, or once a batch it emitted reads its
     * copies, which it leaves to that batch: the rows it keeps move to copies no batch reads.
     */
    int addRows(BatchView batch, BatchRecord record, int rowLo) {
        if (isWindowRead || isCompactionDue()) {
            compactWindow();
        }
        if (windowPool != null && inputBatch != batch) {
            inputBatch = batch;
            inputWindowLo = (int) timestamps.size();
            inputRowShift = rowLo - inputWindowLo;
        }
        final int rowCount = batch.getRowCount();
        int row = rowLo;
        while (row < rowCount && isAddedToWindow(record, row)) {
            row++;
        }
        masterCopier.append(batch, rowLo, row, windowRows);
        return row;
    }

    /**
     * Begins a step over the rows of the window, which master rows follow when {@code hasFollowingRows}, at or after the
     * timestamp the window refused, or else at or after its last. The step matches the horizons that no horizon of a
     * following row precedes, those up to that timestamp plus the first offset, and all of them when no row follows or
     * when the window takes no further row and the step would complete none. Reads no input.
     */
    void beginStep(boolean hasFollowingRows) {
        assert !hasStep() && timestamps.size() > completeRows && (!isFull || hasFollowingRows);
        final int rowCount = (int) timestamps.size();
        final int offsetCount = offsets.length;
        final long lastTimestamp = timestamps.get(rowCount - 1);
        long bound = Long.MAX_VALUE;
        if (hasFollowingRows) {
            bound = saturatedHorizon(isFull ? refusedTimestamp : lastTimestamp, offsets[0]);
            if (isFull && saturatedHorizon(timestamps.get(completeRows), offsets[offsetCount - 1]) > bound) {
                bound = Long.MAX_VALUE;
            }
        }
        this.bound = bound;
        isFull = false;
        masterRecord.of(windowRows);
        heapSize = 0;
        for (int i = 0; i < offsetCount; i++) {
            final int row = offsetRows[i];
            if (row < rowCount) {
                pushHorizon(HorizonTimestampIterator.addTimestampAndOffset(timestamps.get(row), offsets[i]), i);
            }
        }
        // a following row's first horizon is the bound, so the rows the window took have one at or below it, and a
        // full window's first row has its last one unmatched at or below the bound, see isAddedToWindow
        assert heapSize > 0;
        cut = HorizonTimestampIterator.addTimestampAndOffset(timestamps.get(completeRows), offsets[0]);
        firstHorizon = heapHorizons[0];
        lastHorizon = bound == Long.MAX_VALUE
                ? HorizonTimestampIterator.addTimestampAndOffset(lastTimestamp, offsets[offsetCount - 1])
                : Math.min(bound, saturatedHorizon(lastTimestamp, offsets[offsetCount - 1]));
        isMatching = true;
        preparedSlaveCount = 0;
        nextSlave = slaves.size();
    }

    /**
     * Emits the next rows of the complete rows of the window, at most a batch.
     */
    void emit(BatchView output) {
        final int offsetCount = offsets.length;
        int horizonHi = Math.min(completeRows * offsetCount, emitted + BatchRuntime.BATCH_ROW_COUNT);
        // a batch reads the rows of the input in place, or the copies of the rows before them
        final boolean isInPlace = inputBatch != null && emitted >= inputWindowLo * offsetCount;
        if (inputBatch != null && !isInPlace) {
            horizonHi = Math.min(horizonHi, inputWindowLo * offsetCount);
        }
        for (int i = 0, n = slaves.size(); i < n; i++) {
            horizonHi = slaves.getQuick(i).prefixEnd(emitted, horizonHi);
        }
        final BatchView masterRows = isInPlace ? inputBatch : windowRows;
        final int rowShift = isInPlace ? inputRowShift : 0;
        isWindowRead |= windowPool != null && !isInPlace;
        final BatchMapping masterIndexes = output.getIntList(0);
        masterIndexes.clear();
        final ColumnBuffer offsetBuffer = output.getBuffer(masterColumnCount, ColumnType.LONG);
        final ColumnBuffer timestampBuffer = output.getBuffer(masterColumnCount + 1, timestampType);
        offsetBuffer.clear();
        timestampBuffer.clear();
        for (int horizon = emitted; horizon < horizonHi; horizon++) {
            final int row = horizon / offsetCount;
            final long offset = offsets[horizon - row * offsetCount];
            masterIndexes.add(row + rowShift);
            offsetBuffer.appendLong(offset);
            timestampBuffer.appendLong(HorizonTimestampIterator.addTimestampAndOffset(timestamps.get(row), offset));
        }
        mappingKeys.clear();
        for (int i = 0; i < masterColumnCount; i++) {
            final ColumnView column = output.getColumn(i);
            column.copyFrom(masterRows.getColumn(i));
            column.selectMapping(masterIndexes, output, mappingKeys, 1);
        }
        offsetBuffer.publish(output.getColumn(masterColumnCount), null);
        timestampBuffer.publish(output.getColumn(masterColumnCount + 1), null);
        output.setRowCount(horizonHi - emitted);
        for (int i = 0, n = slaves.size(), column = masterColumnCount + 2; i < n; i++) {
            column = slaves.getQuick(i).publish(output, column, emitted);
        }
        emitted = horizonHi;
    }

    /**
     * Ends the owner's input batch, see {@link #addRows}: the batches the steps emit next read the rows the window keeps
     * from it in its copies.
     */
    void endInput() {
        inputBatch = null;
    }

    /**
     * Whether the step has complete rows left to emit, once its sweep ended.
     */
    boolean hasOutput() {
        return !isMatching && emitted < completeRows * offsets.length;
    }

    /**
     * Whether a step is matching or has rows left to emit.
     */
    boolean hasStep() {
        return isMatching || emitted < completeRows * offsets.length;
    }

    /**
     * Adds the master row to the window, false when the window takes no further row: it holds as many rows as the match
     * buffers fit, and the offset span of its first row bounds their timestamps when an input keeps a window of slave
     * rows.
     */
    boolean isAddedToWindow(BatchRecord masterInput, int row) {
        assert !hasStep();
        masterInput.setRow(row);
        final long timestamp = masterInput.getTimestamp(masterTimestampIndex);
        final int size = (int) timestamps.size();
        if (size - completeRows == stepRowCount
                || isSpanBounded && size > completeRows && Long.compareUnsigned(timestamp - timestamps.get(completeRows), span) > 0) {
            isFull = true;
            refusedTimestamp = timestamp;
            return false;
        }
        timestamps.add(timestamp);
        return true;
    }

    /**
     * Prepares the inputs of the step and matches its horizons within a budget. Returns true once every horizon of the
     * step has its matches, false when the budget ran out. A paused read of an input resumes at that input on the next
     * call.
     */
    boolean matchMore() {
        circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
        if (!isMatching) {
            return true;
        }
        final int slaveCount = slaves.size();
        // a slave whose frames its driver does not admit returns with saved state, and the slaves before it end their steps
        int entered = 0;
        try {
            for (; entered < slaveCount; entered++) {
                slaves.getQuick(entered).enterStep();
            }
            return matchSlaves(slaveCount);
        } finally {
            for (int i = 0; i < entered; i++) {
                slaves.getQuick(i).exitStep();
            }
        }
    }

    /**
     * The rows of the window the steps have not emitted.
     */
    int windowRowCount() {
        return (int) timestamps.size() - completeRows;
    }

    /**
     * {@code timestamp} plus {@code offset}, or the nearest long when the sum overflows.
     */
    private static long saturatedHorizon(long timestamp, long offset) {
        final long sum = timestamp + offset;
        if (((timestamp ^ sum) & (offset ^ sum)) < 0) {
            return offset > 0 ? Long.MAX_VALUE : Long.MIN_VALUE;
        }
        return sum;
    }

    /**
     * Drops the rows of the window the steps emitted: the other rows move to the spare copies, which become the window's,
     * and a window that keeps no row and whose copies no batch reads empties its copies in place.
     */
    private void compactWindow() {
        final int emittedRows = completeRows;
        if (emittedRows == windowRows.getRowCount() && !isWindowRead) {
            masterCopier.clear(windowRows);
        } else {
            masterCopier.clear(spareRows);
            masterCopier.append(windowRows, emittedRows, windowRows.getRowCount(), spareRows);
            final BatchView compacted = spareRows;
            spareRows = windowRows;
            windowRows = compacted;
            masterCopier.clear(spareRows);
        }
        isWindowRead = false;
        inputWindowLo = Math.max(0, inputWindowLo - emittedRows);
        inputRowShift += emittedRows;
        dropEmittedRows();
    }

    /**
     * Drops the timestamps and the matches of the rows of the window the steps emitted.
     */
    private void dropEmittedRows() {
        assert !hasStep();
        final int dropped = completeRows;
        final int live = (int) timestamps.size() - dropped;
        Vect.memmove(timestamps.getAddress(), timestamps.getAddress() + ((long) dropped << 3), (long) live << 3);
        timestamps.setPos(live);
        for (int i = 0; i < offsetRows.length; i++) {
            offsetRows[i] -= dropped;
        }
        final int horizons = dropped * offsets.length;
        for (int i = 0, n = slaves.size(); i < n; i++) {
            slaves.getQuick(i).drop(dropped, horizons);
        }
        completeRows = 0;
        emitted = 0;
    }

    /**
     * Whether the rows of the window the steps emitted outnumber the others and their horizons a batch, so that the
     * window drops them, see {@link #compactWindow()}: a drop moves the other rows, which then move again only after
     * as many rows emit.
     */
    private boolean isCompactionDue() {
        assert !hasStep();
        final int live = (int) timestamps.size() - completeRows;
        return completeRows > 0 && (live == 0 || completeRows >= live && (long) completeRows * offsets.length >= BatchRuntime.BATCH_ROW_COUNT);
    }

    private boolean matchSlaves(int slaveCount) {
        final int rowCount = (int) timestamps.size();
        while (preparedSlaveCount < slaveCount) {
            slaves.getQuick(preparedSlaveCount).prepare(cut, firstHorizon, lastHorizon, masterRecord, rowCount, offsets.length);
            preparedSlaveCount++;
        }
        for (int budget = BatchRuntime.BATCH_ROW_COUNT; budget > 0; budget--) {
            if (nextSlave == slaveCount) {
                if (heapSize == 0) {
                    int complete = rowCount;
                    for (int i = 0; i < offsetRows.length; i++) {
                        complete = Math.min(complete, offsetRows[i]);
                    }
                    completeRows = complete;
                    isMatching = false;
                    return true;
                }
                popHorizon(rowCount);
                masterRecord.setRow(horizonRow);
                nextSlave = 0;
            }
            final int index = horizonRow * offsets.length + horizonOffset;
            budget = slaves.getQuick(nextSlave).match(horizon, horizonRow, index, budget);
            if (budget < 0) {
                return false;
            }
            nextSlave++;
        }
        return false;
    }

    private BatchView newWindowRows() {
        return windowPool != null ? new BatchView(masterColumnCount, BatchRuntime.BATCH_ROW_COUNT, windowPool) : new BatchView(masterColumnCount);
    }

    /**
     * Takes the lowest horizon of the heap as the one the inputs match, and puts the next horizon of its offset in its
     * place while it is at or below the bound.
     */
    private void popHorizon(int rowCount) {
        horizon = heapHorizons[0];
        horizonOffset = heapOffsets[0];
        horizonRow = offsetRows[horizonOffset]++;
        final int next = horizonRow + 1;
        if (next < rowCount) {
            final long nextHorizon = HorizonTimestampIterator.addTimestampAndOffset(timestamps.get(next), offsets[horizonOffset]);
            if (nextHorizon <= bound) {
                heapHorizons[0] = nextHorizon;
                siftDown();
                return;
            }
        }
        heapSize--;
        heapHorizons[0] = heapHorizons[heapSize];
        heapOffsets[0] = heapOffsets[heapSize];
        siftDown();
    }

    /**
     * Adds the horizon of the offset to the heap while it is at or below the bound.
     */
    private void pushHorizon(long value, int offset) {
        if (value > bound) {
            return;
        }
        int i = heapSize++;
        while (i > 0) {
            final int parent = (i - 1) >> 1;
            if (heapHorizons[parent] <= value) {
                break;
            }
            heapHorizons[i] = heapHorizons[parent];
            heapOffsets[i] = heapOffsets[parent];
            i = parent;
        }
        heapHorizons[i] = value;
        heapOffsets[i] = offset;
    }

    private void siftDown() {
        final long value = heapHorizons[0];
        final int offset = heapOffsets[0];
        int i = 0;
        while (true) {
            int child = 2 * i + 1;
            if (child >= heapSize) {
                break;
            }
            if (child + 1 < heapSize && heapHorizons[child + 1] < heapHorizons[child]) {
                child++;
            }
            if (value <= heapHorizons[child]) {
                break;
            }
            heapHorizons[i] = heapHorizons[child];
            heapOffsets[i] = heapOffsets[child];
            i = child;
        }
        heapHorizons[i] = value;
        heapOffsets[i] = offset;
    }
}
