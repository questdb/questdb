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
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.griffin.FunctionResolver;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.join.JoinSymbolTableSource;
import io.questdb.std.DirectIntList;
import io.questdb.std.DirectLongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import org.jetbrains.annotations.Nullable;

final class BatchMarkoutJoin implements BatchOperator {
    // the join reads its offsets before its master, and ends without one
    static final BatchTraits TRAITS = BatchTraits.BLOCKING.earlyEnd();
    private static final int INITIAL_WINDOW_ROW_COUNT = 2 * BatchRuntime.BATCH_ROW_COUNT;
    // Each heap entry names an offset stream. Its next pair is ordered by timestamp, master row, then offset row.
    private final DirectLongList masterPositions = new DirectLongList(16, MemoryTag.NATIVE_DEFAULT, true);
    private final DirectIntList heap = new DirectIntList(16, MemoryTag.NATIVE_DEFAULT, true);
    private final DirectLongList horizonTimestamps = new DirectLongList(16, MemoryTag.NATIVE_DEFAULT, true);
    private final int masterColumnCount;
    private final BatchCopier masterCopier;
    private final BatchRecord masterRecord = new BatchRecord();
    private final int masterTimestampIndex;
    private final Function offset;
    private final BatchPipeline slave;
    private final int slaveColumnCount;
    private final BatchCopier slaveCopier;
    private final BatchRecord slaveRecord = new BatchRecord();
    // the slave, whose rows the join copies in full before it reads the master
    private final SweepInput slaveInput;
    private final BatchView slaveRows;
    private final JoinSymbolTableSource symbols;
    private SqlExecutionCircuitBreaker circuitBreaker;
    private int compactionRowCount;
    private int heapSize;
    private boolean needsMasterBatch;
    private BatchView masterRows;
    private BatchView spare;
    private long windowBase;

    BatchMarkoutJoin(BatchPipeline slave, RecordMetadata masterMetadata, RecordMetadata slaveMetadata, int masterTimestampIndex, int offsetIndex)
            throws SqlException {
        this.slave = slave;
        this.slaveInput = new SweepInput(slave, -1, 1);
        this.masterColumnCount = masterMetadata.getColumnCount();
        this.symbols = new JoinSymbolTableSource(masterColumnCount);
        this.masterTimestampIndex = masterTimestampIndex;
        this.slaveColumnCount = slaveMetadata.getColumnCount();
        this.masterRows = new BatchView(masterColumnCount);
        this.spare = new BatchView(masterColumnCount);
        this.slaveRows = new BatchView(slaveColumnCount);
        this.offset = FunctionResolver.createColumn(0, offsetIndex, slaveMetadata);
        this.masterCopier = BatchCopier.forExecution(masterMetadata);
        this.slaveCopier = BatchCopier.forExecution(slaveMetadata);
    }

    @Override
    public void close() {
        Throwable failure = release(null);
        failure = Misc.freeBestEffort(failure, slave);
        Misc.free(masterRows);
        Misc.free(spare);
        Misc.free(slaveRows);
        Misc.free(offset);
        Misc.free(masterRecord);
        Misc.free(slaveRecord);
        Misc.free(slaveInput);
        CairoException.rethrowCleanupFailure(failure);
    }

    @Override
    public SymbolTable getSymbolTable(int columnIndex) {
        return symbols.getSymbolTable(columnIndex);
    }

    @Override
    public SymbolTable newSymbolTable(int columnIndex) {
        return symbols.newSymbolTable(columnIndex);
    }

    @Override
    public Progress execute(BatchView input, BatchView output) {
        if (needsMasterBatch) {
            if (masterRows.getRowCount() >= compactionRowCount) {
                compact();
            }
            if (input.getRowCount() > Integer.MAX_VALUE - masterRows.getRowCount()) {
                throw CairoException.nonCritical().put("markout horizon window exceeds the supported row count");
            }
            masterCopier.append(input, 0, input.getRowCount(), masterRows);
            if (heapSize == 0) {
                startHeap();
            } else {
                updateHead(heap.get(0));
            }
            needsMasterBatch = false;
        }
        emit(output, false);
        return needsMasterBatch ? Progress.NEED_INPUT : Progress.HAVE_MORE_OUTPUT;
    }

    @Override
    public Progress finish(BatchView output) {
        if (heapSize == 0) {
            output.setRowCount(0);
            return Progress.FINISHED;
        }
        if (needsMasterBatch) {
            removeHead();
            needsMasterBatch = false;
        }
        emit(output, true);
        return heapSize == 0 ? Progress.FINISHED : Progress.HAVE_MORE_OUTPUT;
    }

    @Override
    public int getColumnCount() {
        return masterColumnCount + slaveColumnCount;
    }

    @Override
    public void beginOpen(SymbolTableSource input, long inputSize, BatchOpen open) throws SqlException {
        final SqlExecutionContext executionContext = open.getExecutionContext();
        circuitBreaker = executionContext.getCircuitBreaker();
        final MemoryTracker memoryTracker = executionContext.getMemoryTracker();
        symbols.of(input, slave);
        masterRows.open(memoryTracker);
        spare.open(memoryTracker);
        slaveRows.open(memoryTracker);
        reopen(horizonTimestamps, memoryTracker);
        reopen(masterPositions, memoryTracker);
        heap.setMemoryTracker(memoryTracker);
        heap.reopen();
        heap.clear();
        slave.beginOpen(open);
        open.then(this::openAfterInputs);
    }

    private void openAfterInputs(BatchOpen open) throws SqlException {
        offset.init(slave, open.getExecutionContext());
        masterCopier.clear(masterRows);
        slaveCopier.clear(slaveRows);
        slaveInput.open();
        windowBase = 0;
        heapSize = 0;
        needsMasterBatch = true;
        compactionRowCount = INITIAL_WINDOW_ROW_COUNT;
    }

    @Override
    public @Nullable Throwable release(@Nullable Throwable failure) {
        symbols.of(null, null);
        slaveInput.release();
        failure = slave.release(failure);
        failure = masterRows.release(failure);
        failure = spare.release(failure);
        failure = slaveRows.release(failure);
        failure = Function.cursorClosed(failure, offset);
        horizonTimestamps.close();
        masterPositions.close();
        heap.close();
        return failure;
    }

    @Override
    public long reportedSize(long masterSize) {
        final long slaveSize = slave.reportedSize();
        return masterSize >= 0 && slaveSize >= 0 && (slaveSize == 0 || masterSize <= Long.MAX_VALUE / slaveSize) ? masterSize * slaveSize : -1;
    }

    @Override
    public BatchTraits traits() {
        return TRAITS;
    }

    @Override
    public boolean prepareInput() {
        if (!slaveInput.isDone()) {
            final long size = slave.reportedSize();
            if (size > Integer.MAX_VALUE) {
                throw CairoException.nonCritical().put("markout horizon offset count too large [offsetCount=").put(size)
                        .put(", maxCount=").put(Integer.MAX_VALUE).put(']');
            }
            // a paused read keeps the offsets copied before it, and the reads resume after them on the next call
            while (slaveInput.ensureRow(false)) {
                final int rowCount = slaveInput.rowCount();
                if (rowCount > Integer.MAX_VALUE - slaveRows.getRowCount()) {
                    throw CairoException.nonCritical().put("markout horizon offset count too large");
                }
                slaveCopier.append(slaveInput.batch(), 0, rowCount, slaveRows);
                slaveInput.advanceTo(rowCount);
            }
            masterRecord.of(masterRows);
            slaveRecord.of(slaveRows);
        }
        return slaveRows.getRowCount() > 0;
    }

    private static void reopen(DirectLongList list, @Nullable MemoryTracker memoryTracker) {
        list.setMemoryTracker(memoryTracker);
        list.reopen();
        list.clear();
    }

    private void compact() {
        long firstRow = windowBase + masterRows.getRowCount();
        for (int i = 0; i < heapSize; i++) {
            firstRow = Math.min(firstRow, masterPositions.get(heap.get(i)));
        }
        final int dropped = Math.toIntExact(firstRow - windowBase);
        final int kept = masterRows.getRowCount() - dropped;
        masterCopier.clear(spare);
        masterCopier.append(masterRows, dropped, masterRows.getRowCount(), spare);
        final BatchView compacted = spare;
        spare = masterRows;
        masterRows = compacted;
        masterRecord.of(masterRows);
        windowBase = firstRow;
        compactionRowCount = (int) Math.min(Integer.MAX_VALUE, Math.max(2L * kept, INITIAL_WINDOW_ROW_COUNT));
    }

    private void emit(BatchView output, boolean isEnd) {
        circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
        final BatchMapping masterIndexes = output.getIntList(0);
        final BatchMapping slaveIndexes = output.getIntList(1);
        masterIndexes.clear();
        slaveIndexes.clear();
        while (heapSize > 0 && masterIndexes.size() < BatchRuntime.BATCH_ROW_COUNT) {
            final int slaveRow = heap.get(0);
            final long row = masterPositions.get(slaveRow);
            masterIndexes.add((int) (row - windowBase));
            slaveIndexes.add(slaveRow);
            masterPositions.set(slaveRow, row + 1);
            if (row + 1 < windowBase + masterRows.getRowCount()) {
                updateHead(slaveRow);
            } else if (isEnd) {
                removeHead();
            } else {
                needsMasterBatch = true;
                break;
            }
        }
        for (int i = 0; i < masterColumnCount; i++) {
            final ColumnView column = output.getColumn(i);
            column.copyFrom(masterRows.getColumn(i));
            column.mapIndexed(masterIndexes);
        }
        for (int i = 0; i < slaveColumnCount; i++) {
            final ColumnView column = output.getColumn(masterColumnCount + i);
            column.copyFrom(slaveRows.getColumn(i));
            column.mapIndexed(slaveIndexes);
        }
        output.setRowCount((int) masterIndexes.size());
    }

    private boolean isBefore(int a, int b) {
        final long sumA = horizonTimestamps.get(a);
        final long sumB = horizonTimestamps.get(b);
        if (sumA != sumB) {
            return sumA < sumB;
        }
        final long rowA = masterPositions.get(a);
        final long rowB = masterPositions.get(b);
        return rowA != rowB ? rowA < rowB : a < b;
    }

    private void removeHead() {
        heapSize--;
        heap.set(0, heap.get(heapSize));
        siftDown(0);
    }

    private void siftDown(int index) {
        if (heapSize == 0) {
            return;
        }
        final int stream = heap.get(index);
        while (index < heapSize / 2) {
            final int left = 2 * index + 1;
            final int right = left + 1;
            final int child = right < heapSize && isBefore(heap.get(right), heap.get(left)) ? right : left;
            final int next = heap.get(child);
            if (!isBefore(next, stream)) {
                break;
            }
            heap.set(index, next);
            index = child;
        }
        heap.set(index, stream);
    }

    private void startHeap() {
        final int slaveRowCount = slaveRows.getRowCount();
        for (int i = 0; i < slaveRowCount; i++) {
            horizonTimestamps.add(timestampWithOffset(0, i));
            masterPositions.add(0);
            heap.add(i);
        }
        heapSize = slaveRowCount;
        for (int i = heapSize / 2 - 1; i >= 0; i--) {
            siftDown(i);
        }
    }

    private void updateHead(int stream) {
        horizonTimestamps.set(stream, timestampWithOffset(masterPositions.get(stream), stream));
        siftDown(0);
    }

    private long timestampWithOffset(long row, int slaveRow) {
        masterRecord.setRow((int) (row - windowBase));
        slaveRecord.setRow(slaveRow);
        return masterRecord.getTimestamp(masterTimestampIndex) + offset.getLong(slaveRecord);
    }
}
