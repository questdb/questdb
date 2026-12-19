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
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.cairo.sql.async.AsyncQueryErrorState;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.Unsafe;
import io.questdb.std.Vect;
import org.jetbrains.annotations.Nullable;

/**
 * Registers groups in the result directory in first-input order. The workers update the resulting slots directly,
 * each group always on the same worker and in row order. The result cursor reads those slots in directory
 * order. Each worker owns its argument functions, symbol readers and variable-size aggregate state for the execution.
 */
final class BatchSlotAggregate implements BatchOperator {
    private final int[] activePartitions;
    private final boolean canBuffer;
    private final int columnCount;
    private final AsyncQueryErrorState keyFailure = new AsyncQueryErrorState();
    private final ObjList<AggregateKernelSet> kernels;
    private final BatchRecord record = new BatchRecord();
    private final EmittedBatches selectionBatches = new EmittedBatches();
    private final int[] keysPerWorker;
    private final BatchPartitionTasks tasks;
    private final @Nullable TimestampRuns timestampRuns;
    private final ObjList<Worker> workers;
    private BufferedGroupInput buffered;
    private BatchSource bufferedSource;
    private SqlExecutionCircuitBreaker ownerBreaker;
    private boolean repeatedKeys;
    private @Nullable BatchView directInput;
    private GroupSlots slots;
    private SymbolTableSource symbols;
    private boolean updatingBuffered;

    BatchSlotAggregate(RecordMetadata metadata, ObjList<AggregateKernelSet> kernels, boolean canBuffer, @Nullable TimestampRuns timestampRuns) {
        this.timestampRuns = timestampRuns;
        keysPerWorker = timestampRuns == null ? null : new int[kernels.size()];
        this.canBuffer = canBuffer;
        this.columnCount = metadata.getColumnCount();
        activePartitions = new int[kernels.size()];
        this.kernels = kernels;
        workers = new ObjList<>(kernels.size());
        for (int i = 0; i < kernels.size(); i++) {
            final AggregateKernelSet set = kernels.getQuick(i);
            if (canBuffer || timestampRuns != null) {
                set.bindSelectedColumns();
            }
            workers.add(new Worker(metadata, set));
        }
        tasks = new BatchPartitionTasks(kernels.size(), this::updatePartition);
    }

    @Override
    public void close() {
        tasks.release();
        Throwable failure = releaseWorkers(null);
        failure = Misc.freeBestEffort(failure, buffered);
        failure = Misc.freeObjListBestEffort(failure, kernels);
        kernels.clear();
        failure = Misc.freeObjListBestEffort(failure, workers);
        workers.clear();
        CairoException.rethrowCleanupFailure(Misc.freeBestEffort(failure, record));
    }

    @Override
    public Progress execute(BatchView input, BatchView output) {
        if (slots.holdsSums()) {
            ownerBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
            slots.addSums(input);
        } else if (bufferedSource != null && canRetain(input)) {
            updatePublished(input);
        } else {
            if (buffered != null) {
                buffered.forgetKeys();
            }
            updateBatch(input);
        }
        output.setRowCount(0);
        return Progress.NEED_INPUT;
    }

    @Override
    public Progress finish(BatchView output) {
        if (slots.holdsSums()) {
            output.setRowCount(0);
            return Progress.FINISHED;
        }
        // Result slots may still point into a worker's heap. Its row selections are exhausted in either case.
        Throwable failure = buffered == null ? null : buffered.release(null);
        for (int i = 0; i < workers.size(); i++) {
            final Worker worker = workers.getQuick(i);
            if (worker.kernels.canBufferWithLimit()) {
                failure = worker.kernels.release(failure);
                failure = worker.release(failure);
            } else {
                worker.rows.close();
                worker.kernels.releaseSelectionIndexes();
            }
        }
        CairoException.rethrowCleanupFailure(failure);
        output.setRowCount(0);
        return Progress.FINISHED;
    }

    @Override
    public int getColumnCount() {
        return columnCount;
    }

    @Override
    public SymbolTable getSymbolTable(int index) {
        return symbols.getSymbolTable(index);
    }

    @Override
    public SymbolTable newSymbolTable(int index) {
        return symbols.newSymbolTable(index);
    }

    @Override
    public void beginOpen(SymbolTableSource input, long size, BatchOpen open) throws SqlException {
        final SqlExecutionContext context = open.getExecutionContext();
        symbols = input;
        ownerBreaker = context.getCircuitBreaker();
        if (input instanceof DriverSegment segment && segment.isReadingSingleFrame() && canSumInDirectory()) {
            slots.useSums(kernels.getQuick(0).singleSumColumn());
            return;
        }
        tasks.open(context);
        final MemoryTracker tracker = context.getMemoryTracker();
        if (timestampRuns != null) {
            // Different timestamp buckets can send most of a batch to different workers. Each keeps its peak selection.
            selectionBatches.open(tracker, workers.size() * kernels.getQuick(0).selectionRowBytes());
        }
        if (canBuffer && slots.hasNumericKey() && tasks.hasWorkers() && input instanceof BatchSource source
                && (tracker == null || !tracker.hasLimit() || kernels.getQuick(0).canBufferWithLimit())) {
            // A sliced argument leaves only its last slice in the worker's row map. A growing heap can need the remaining quota.
            bufferedSource = source;
            if (buffered == null) {
                buffered = new BufferedGroupInput(workers.size(), columnCount);
            }
            buffered.open(context);
        }
        for (int i = 0, n = workers.size(); i < n; i++) {
            final Worker worker = workers.getQuick(i);
            worker.open(input, context);
            kernels.getQuick(i).openForSlotSelections(worker, context);
        }
    }

    @Override
    public @Nullable Throwable release(@Nullable Throwable failure) {
        try {
            tasks.release();
        } catch (Throwable th) {
            return Misc.foldCleanupFailure(failure, th);
        }
        return releaseWorkers(failure);
    }

    private @Nullable Throwable releaseWorkers(@Nullable Throwable failure) {
        bufferedSource = null;
        if (buffered != null) {
            failure = buffered.release(failure);
        }
        for (int i = 0, n = workers.size(); i < n; i++) {
            failure = kernels.getQuick(i).release(failure);
            failure = workers.getQuick(i).release(failure);
        }
        symbols = null;
        ownerBreaker = null;
        return failure;
    }

    void bind(GroupSlots slots) {
        this.slots = slots;
    }

    boolean canSumInDirectory() {
        return canBuffer && slots.hasLongKey() && kernels.getQuick(0).singleSumColumn() >= 0;
    }

    private boolean canRetain(BatchView input) {
        final int count = input.getRowCount();
        return count > 1 && count <= BatchRuntime.BATCH_ROW_COUNT && slots.canProbeNumericKeys() && input.canRetainColumns();
    }

    private Worker addRow(int row) {
        record.setRow(row);
        final long found = slots.resolve(record);
        final boolean isNew = found < 0;
        final long slot = isNew ? ~found : found;
        final Worker worker = workers.getQuick(slots.partitionOf(slot));
        worker.add(row, slots.addressOf(slot), isNew);
        return worker;
    }

    /** All keys in this run have readable fixed values. Only distinct groups can change places within a worker. */
    private int addTimestampRuns(int row, int limit, long timestamps, long integers, int workerLimit) {
        while (row < limit) {
            final long value = Unsafe.getLong(timestamps + ((long) row << 3));
            int end = row + 1;
            while (end < limit && Unsafe.getLong(timestamps + ((long) end << 3)) == value) {
                end++;
            }
            final int count = end - row;
            final int period = count < 4 ? 0 : integers == 0 ? 1 : TimestampRuns.distinctPeriod(integers + ((long) row << 2), count);
            if (period == 0) {
                while (row < end) {
                    final Worker worker = addRow(row++);
                    if (worker.rows.size() == workerLimit) {
                        return row;
                    }
                }
            } else if (workerLimit > 0) {
                java.util.Arrays.fill(keysPerWorker, 0);
                // Admit the first occurrences before storing the remaining cycles of these same groups.
                for (int i = 0; i < period; i++) {
                    record.setRow(row);
                    final long found = slots.resolve(record);
                    final long slot = found < 0 ? ~found : found;
                    final int partition = slots.partitionOf(slot);
                    final Worker worker = workers.getQuick(partition);
                    timestampRuns.cycleSlots[i] = slot;
                    keysPerWorker[partition]++;
                    worker.add(row++, slots.addressOf(slot), found < 0);
                    if (worker.rows.size() == workerLimit) {
                        return row;
                    }
                }
                int cycles = (end - row) / period;
                for (int p = 0; p < workers.size(); p++) {
                    if (keysPerWorker[p] > 0) {
                        cycles = Math.min(cycles, (workerLimit - (int) workers.getQuick(p).rows.size()) / keysPerWorker[p]);
                    }
                }
                if (cycles > 0) {
                    final int stop = row + cycles * period;
                    boolean full = false;
                    for (int i = 0; i < period; i++) {
                        final long slot = timestampRuns.cycleSlots[i];
                        final Worker worker = workers.getQuick(slots.partitionOf(slot));
                        worker.addStride(row + i, stop, period, slots.addressOf(slot), false);
                        full |= worker.rows.size() == workerLimit;
                    }
                    row = stop;
                    if (full) {
                        return row;
                    }
                }
                // The incomplete final cycle ends at the source run's tail or the first full receiving worker.
                for (int i = 0; row < end && i < period; i++) {
                    final long slot = timestampRuns.cycleSlots[i];
                    final Worker worker = workers.getQuick(slots.partitionOf(slot));
                    worker.add(row++, slots.addressOf(slot), false);
                    if (worker.rows.size() == workerLimit) {
                        return row;
                    }
                }
                assert row == end;
            } else {
                // Register in first-occurrence order. Within a group, every stride then visits its rows in input order.
                for (int first = row; first < row + period; first++) {
                    record.setRow(first);
                    final long found = slots.resolve(record);
                    final boolean isNew = found < 0;
                    final long slot = isNew ? ~found : found;
                    workers.getQuick(slots.partitionOf(slot)).addStride(first, end, period, slots.addressOf(slot), isNew);
                }
                row = end;
            }
        }
        return row;
    }

    private void raiseWorkerError() {
        Worker failed = null;
        for (int i = 0, n = workers.size(); i < n; i++) {
            final Worker worker = workers.getQuick(i);
            if (worker.error.hasError() && (failed == null || worker.failedRow < failed.failedRow)) {
                failed = worker;
            }
        }
        if (failed != null) {
            failed.error.throwError();
        }
    }

    /** Updates a prefix of the remaining rows, stopping when a partition fills its own argument budget. */
    private int update(BatchView input, int row) {
        final int remaining = input.getRowCount() - row;
        final int workerLimit = timestampRuns == null ? remaining : Math.min(remaining, selectionBatches.getRows());
        boolean canFill = false;
        for (int i = 0, n = workers.size(); i < n; i++) {
            final Worker worker = workers.getQuick(i);
            worker.begin(remaining);
            canFill |= worker.rowLimit < remaining;
        }
        long timestamps = !canFill && timestampRuns != null ? input.getColumn(timestampRuns.timestampColumn).contiguousAddress(3) : 0;
        final boolean denseArguments = timestamps != 0 && kernels.getQuick(0).canUpdateExisting(input);
        long integers = 0;
        if (timestamps != 0 && timestampRuns.integerColumn >= 0) {
            integers = denseArguments ? input.getColumn(timestampRuns.integerColumn).contiguousAddress(2) : 0;
            if (integers == 0) {
                timestamps = 0;
            }
        }
        final boolean direct = timestamps != 0 && denseArguments;
        final int size = direct ? input.getRowCount() : row + workerLimit;
        record.of(input);
        keyFailure.clear();
        try {
            if (timestamps != 0) {
                row = addTimestampRuns(row, size, timestamps, integers, direct && workerLimit < remaining ? workerLimit : 0);
            } else {
                while (row < size) {
                    final Worker worker = addRow(row++);
                    if (canFill && worker.rows.size() == worker.rowLimit) {
                        break;
                    }
                }
            }
        } catch (RuntimeException e) {
            BatchOperator.checkRowError(e);
            keyFailure.setError(e);
        }
        ownerBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
        int active = 0;
        for (int i = 0, n = workers.size(); i < n; i++) {
            final Worker worker = workers.getQuick(i);
            if (worker.rows.size() > 0) {
                if (!direct) {
                    worker.select(input);
                }
                activePartitions[active++] = i;
            }
        }
        if (active > 0) {
            directInput = direct ? input : null;
            try {
                tasks.run(active);
            } finally {
                directInput = null;
            }
        }
        // Workers received only rows before a failing key. Their earliest failed argument therefore comes first.
        raiseWorkerError();
        if (keyFailure.hasError()) {
            keyFailure.throwError();
        }
        return row;
    }

    private void updateBatch(BatchView input) {
        int row = 0;
        while (row < input.getRowCount()) {
            row = update(input, row);
        }
    }

    private void updatePartition(int item, int task) {
        final int p = activePartitions[item];
        final Worker worker = workers.getQuick(p);
        if (!updatingBuffered) {
            if (directInput != null) {
                worker.updateBuffered(directInput);
            } else {
                worker.update();
            }
            return;
        }
        final boolean countCopies = repeatedKeys && buffered.canCountCopies(worker.kernels);
        for (int batch = 0, n = buffered.count(); batch < n; batch++) {
            tasks.breaker(task).statefulThrowExceptionIfTrippedTimeThrottled();
            if (countCopies) {
                final int count = (int) worker.rows.size();
                worker.kernels.updateExisting(buffered.get(batch), worker.rows.getAddress(), 0, worker.kernels.rowStates().getAddress(),
                        count, batch + 1 == n ? n : 0);
                worker.rowIdLo += count;
                continue;
            }
            if (!repeatedKeys) {
                final int updated = buffered.loadOrUpdate(batch, p, worker.rows, worker.kernels);
                if (updated >= 0) {
                    worker.rowIdLo += updated;
                    continue;
                }
            }
            if (worker.rows.size() > 0) {
                worker.updateBuffered(buffered.get(batch));
                if (worker.error.hasError()) {
                    worker.failedRow += batch * BatchRuntime.BATCH_ROW_COUNT;
                    return;
                }
            }
        }
    }

    /**
     * Keeps only successful batches already published by the source. It can neither run a producer nor wait while
     * retaining one of its buffers. A single-row or unretainable view ends this group before it is evaluated.
     */
    private void updatePublished(BatchView input) {
        Throwable failure = null;
        buffered.beginUse();
        try {
            buffered.retain(input);
            BatchView tail = null;
            while (buffered.canTakeMore()) {
                ownerBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
                final BatchView next = bufferedSource.nextBuffered();
                if (next == null) {
                    break;
                }
                if (!canRetain(next)) {
                    tail = next;
                    break;
                }
                buffered.retain(next);
            }
            final long groups = slots.getGroupCount();
            repeatedKeys = buffered.repeatsKeys(slots);
            if (!repeatedKeys && !buffered.tryPrepare(slots)) {
                buffered.releaseForRegistration();
                for (int i = 0, n = buffered.count(); i < n; i++) {
                    updateBatch(buffered.get(i));
                    if (i + 1 < n) {
                        buffered.releaseConsumed();
                    }
                }
            } else {
                int active = 0;
                for (int i = 0, n = workers.size(); i < n; i++) {
                    final Worker worker = workers.getQuick(i);
                    worker.error.clear();
                    if (repeatedKeys ? worker.rows.size() > 0 : buffered.hasPartition(i)) {
                        activePartitions[active++] = i;
                    } else {
                        worker.rows.clear();
                    }
                }
                updatingBuffered = true;
                try {
                    tasks.run(active);
                } finally {
                    updatingBuffered = false;
                }
                raiseWorkerError();
            }
            if (tail != null) {
                buffered.forgetKeys();
                updateBatch(tail);
            } else if (!repeatedKeys) {
                // A newly started row points to the kernels' scratch after its first update.
                if (groups == slots.getGroupCount()) {
                    buffered.rememberKeys(slots);
                } else {
                    buffered.forgetKeys();
                }
            }
        } catch (Throwable th) {
            failure = th;
            throw th;
        } finally {
            final Throwable released = buffered.releaseLeases(failure);
            buffered.endUse();
            if (failure == null) {
                CairoException.rethrowCleanupFailure(released);
            }
        }
    }

    static final class TimestampRuns {
        // Bound the cost of checking each distinct key in a prospective period.
        private static final int MAX_PERIOD = 64;
        private final long[] cycleSlots = new long[MAX_PERIOD];
        private final int integerColumn;
        private final int timestampColumn;

        TimestampRuns(int timestampColumn, int integerColumn) {
            this.timestampColumn = timestampColumn;
            this.integerColumn = integerColumn;
        }

        /** A repeated prefix is reusable only if each key has one position within its period. */
        private static int distinctPeriod(long keys, int count) {
            final int first = Unsafe.getInt(keys);
            final int max = Math.min(MAX_PERIOD, count / 2);
            for (int period = 1; period <= max; period++) {
                if (Unsafe.getInt(keys + ((long) period << 2)) == first) {
                    if (!Vect.memeq(keys, keys + ((long) period << 2), (long) (count - period) << 2)) {
                        return 0;
                    }
                    for (int i = 1; i < period; i++) {
                        final int value = Unsafe.getInt(keys + ((long) i << 2));
                        for (int prior = 1; prior < i; prior++) {
                            if (Unsafe.getInt(keys + ((long) prior << 2)) == value) {
                                return 0;
                            }
                        }
                    }
                    return period;
                }
            }
            return 0;
        }
    }

    private static final class Worker extends GroupPartitionInput {
        private final AsyncQueryErrorState error = new AsyncQueryErrorState();
        private final AggregateKernelSet kernels;
        private int failedRow;
        private long rowIdLo;
        private int rowLimit;

        Worker(RecordMetadata metadata, AggregateKernelSet kernels) {
            super(metadata);
            this.kernels = kernels;
        }

        void add(int row, long address, boolean isNew) {
            kernels.appendSlot(address, isNew);
            rows.add(row);
        }

        void addStride(int first, int end, int stride, long address, boolean isNew) {
            final int start = (int) rows.size();
            final int count = (end - 1 - first) / stride + 1;
            final int needed = start + count;
            if (needed > rows.getCapacity()) {
                rows.setCapacity(needed);
            }
            rows.setPos(needed);
            final long indexes = rows.getAddress() + ((long) start << 2);
            for (int i = 0, row = first; i < count; i++, row += stride) {
                Unsafe.putInt(indexes + ((long) i << 2), row);
            }
            if (needed > kernels.rowStates().getCapacity()) {
                kernels.rowStates().setCapacity(rows.getCapacity());
            }
            kernels.rowStates().setPos(needed);
            if (isNew) {
                kernels.setSlot(start, address, true);
            }
            Vect.setMemoryLong(kernels.rowStates().getAddress() + ((long) start << 3), address, count);
        }

        void begin(int size) {
            rows.clear();
            error.clear();
            rowLimit = Math.min(size, kernels.getSliceRows());
            kernels.beginBatch(0);
        }

        @Override
        void open(SymbolTableSource input, SqlExecutionContext context) {
            super.open(input, context);
            rowIdLo = 0;
        }

        void update() {
            final int count = view.getRowCount();
            if (count > 0) {
                kernels.prepare(view, rowIdLo, count);
                updatePrepared(count);
            }
        }

        void updateBuffered(BatchView input) {
            if (kernels.prepareSelected(input, rows)) {
                updatePrepared((int) rows.size());
            } else {
                select(input);
                update();
            }
        }

        private void updatePrepared(int count) {
            final int stop = kernels.update(count);
            if (stop < count) {
                failedRow = rows.get(stop);
                try {
                    kernels.raise();
                } catch (RuntimeException e) {
                    BatchOperator.checkRowError(e);
                    error.setError(e);
                }
            } else {
                kernels.measureSlice(count);
            }
            rowIdLo += count;
        }
    }
}
