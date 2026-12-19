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
import io.questdb.cairo.map.MapRecord;
import io.questdb.cairo.map.MapRecordCursor;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.cairo.sql.async.AsyncQueryErrorState;
import io.questdb.griffin.QueryPendingException;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.mp.continuation.FiberWaitCoordinator;
import io.questdb.mp.continuation.TaskWait;
import io.questdb.std.DirectIntList;
import io.questdb.std.DirectLongList;
import io.questdb.std.Hash;
import io.questdb.std.IntList;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.Unsafe;
import org.jetbrains.annotations.Nullable;

import java.util.Arrays;
import java.util.BitSet;

/**
 * The ordered partitioned aggregation of a keyed aggregate (design 3.9): the owner reads the batches of its input in
 * input order, finds the partition of each row by the hash of its key, which it computes once per row, and the task of
 * each partition adds the partition's rows of the batch to its groups in row order, so every group takes its rows in
 * input order and its value equals a serial aggregation's bit for bit, whatever the merge rule of its aggregates. The
 * owner passes the first row of each group on, in row order, for the aggregate that finalizes the partitions to lay its
 * groups out as a serial aggregation does, and gives those groups the values of the partitions, see
 * {@link #mergeInto}. A key of any type works: the hash is the one the maps of the groups give the key, so the final
 * aggregate finds the partition of each of its groups from its map record; keys that are columns of fixed-width values
 * hash from their values instead, which the owner reads from the batch and the final aggregate from its map record,
 * without encoding a key per row. Computed keys are materialized ahead of the split and travel with the input.
 * <p>
 * A key that fails on the owner ends the rows the partitions take at its row, and a partition whose update fails at a
 * row records the failure; the owner raises the failure of the earliest row once every partition updated the batch,
 * the key's at its own row, as a serial aggregation raises the failure of the first row that fails, reading the key of
 * a row before its arguments.
 */
final class BatchPartitionAggregate implements BatchOperator {
    private final int columnCount;
    private final ObjList<MapRecordCursor> destinations = new ObjList<>();
    private final ObjList<DirectLongList> finalRows = new ObjList<>();
    private final BitSet first = new BitSet();
    // A single INT, SYMBOL or LONG key can be hashed directly without encoding it in a map key.
    private final DirectIntList partitions = new DirectIntList(BatchRuntime.BATCH_ROW_COUNT, MemoryTag.NATIVE_DEFAULT, true);
    private final int[] partitionSizes;
    private final long[] partitionWrites;
    private final int singleKeyColumn;
    private final int singleKeyType;
    private final AsyncQueryErrorState keyFailure = new AsyncQueryErrorState();
    private final LongList mappingKeys = new LongList();
    private final ObjList<BatchPartialAggregate> partials;
    private final ProgressWait progress = new ProgressWait();
    private final BatchRecord record = new BatchRecord();
    private final ObjList<TaskInput> taskInputs;
    private final BatchPartitionTasks tasks;
    // the waits of the partitions' aggregations, whose wakes signal the progress; null without saved arguments
    private final @Nullable ObjList<PartitionWait> waits;
    private BatchView batch;
    private boolean canSuspend;
    private SymbolTableSource input;
    private int keyFailedRow;

    /**
     * Takes the partial states. A negative singleKeyColumn identifies a compound key.
     */
    BatchPartitionAggregate(RecordMetadata metadata, int singleKeyColumn, ObjList<BatchPartialAggregate> partials) {
        this.columnCount = metadata.getColumnCount();
        this.partials = partials;
        this.partitionSizes = new int[partials.size()];
        this.partitionWrites = new long[partials.size()];
        this.singleKeyColumn = singleKeyColumn;
        this.singleKeyType = singleKeyColumn < 0 ? ColumnType.UNDEFINED : metadata.getColumnType(singleKeyColumn);
        tasks = new BatchPartitionTasks(partials.size(), (partition, task) -> aggregate(partition));
        waits = partials.getQuick(0).getState().hasSavedArguments() ? new ObjList<>(partials.size()) : null;
        taskInputs = new ObjList<>(partials.size());
        for (int i = 0, n = partials.size(); i < n; i++) {
            taskInputs.add(new TaskInput(metadata));
            if (waits != null) {
                waits.add(new PartitionWait());
            }
            finalRows.add(new DirectLongList(16, MemoryTag.NATIVE_DEFAULT, true));
        }
    }

    @Override
    public void close() {
        tasks.release();
        Throwable failure = releasePartitions(null);
        failure = Misc.freeObjListBestEffort(failure, partials);
        partials.clear();
        failure = Misc.freeObjListBestEffort(failure, taskInputs);
        taskInputs.clear();
        CairoException.rethrowCleanupFailure(Misc.freeBestEffort(failure, record));
    }

    @Override
    public Progress execute(BatchView input, BatchView output) {
        final int count = partials.size();
        if (batch == null) {
            batch = input;
            partitionRows(input, count);
        }
        assert batch == input;
        if (waits != null) {
            progress.resume();
            canSuspend = TaskWait.current() != null;
            // A wait that fires during dispatch signals the group immediately.
            progress.observe();
        }
        tasks.run(count);
        if (canSuspend) {
            for (int i = 0; i < count; i++) {
                if (!waits.getQuick(i).complete) {
                    // returns with saved state: the execution runs the incomplete partitions again
                    progress.await();
                }
            }
        }
        batch = null;
        TaskInput failed = null;
        first.clear();
        for (int i = 0; i < count; i++) {
            final TaskInput task = taskInputs.getQuick(i);
            if (task.failure.hasError() && (failed == null || task.failedRow < failed.failedRow)) {
                failed = task;
            }
            for (int j = 0, n = (int) task.newKeys.size(); j < n; j++) {
                first.set(task.rows.get(task.newKeys.get(j)));
            }
            task.rowIdLo += task.rows.size();
        }
        if (failed != null && failed.failedRow < keyFailedRow) {
            failed.failure.throwError();
        }
        if (keyFailure.hasError()) {
            keyFailure.throwError();
        }
        final BatchMapping selection = output.getIntList(0);
        selection.clear();
        for (int i = first.nextSetBit(0); i >= 0; i = first.nextSetBit(i + 1)) {
            selection.add(i);
        }
        BatchFilter.select(input, selection, output, mappingKeys);
        return Progress.NEED_INPUT;
    }

    @Override
    public Progress finish(BatchView output) {
        output.setRowCount(0);
        return Progress.FINISHED;
    }

    @Override
    public int getColumnCount() {
        return columnCount;
    }

    @Override
    public SymbolTable getSymbolTable(int index) {
        return input.getSymbolTable(index);
    }

    @Override
    public SymbolTable newSymbolTable(int index) {
        return input.newSymbolTable(index);
    }

    @Override
    public void beginOpen(SymbolTableSource input, long size, BatchOpen batchOpen) throws SqlException {
        final SqlExecutionContext context = batchOpen.getExecutionContext();
        this.input = input;
        tasks.open(context);
        progress.of(context);
        partitions.setMemoryTracker(context.getMemoryTracker());
        partitions.reopen();
        for (int i = 0, n = partials.size(); i < n; i++) {
            final TaskInput taskInput = taskInputs.getQuick(i);
            taskInput.open(input, context);
            partials.getQuick(i).beginOpen(taskInput, size, batchOpen);
            finalRows.getQuick(i).setMemoryTracker(context.getMemoryTracker());
        }
    }

    @Override
    public @Nullable Throwable release(@Nullable Throwable failure) {
        try {
            tasks.release();
        } catch (Throwable th) {
            // A worker may still be using its partition.
            return Misc.foldCleanupFailure(failure, th);
        }
        return releasePartitions(failure);
    }

    /**
     * Gives the groups of {@code target}, which the first rows of the groups the partitions found registered, the values
     * of the same groups in the partitions: the tasks of the partitions copy them batch by batch of groups, each to the
     * groups of its own partition, which the hash of the key of a group's map record names.
     */
    void mergeInto(AggregateState target, SqlExecutionCircuitBreaker circuitBreaker) {
        final int count = partials.size();
        // The destination is sealed. Each partition writes only its own groups through an independent record.
        final MapRecordCursor cursor = target.groupCursor();
        final MapRecord record = cursor.getRecord();
        for (int i = 0; i < count; i++) {
            destinations.add(target.newGroupCursor());
            finalRows.getQuick(i).reopen();
        }
        final int keyOffset = target.getKeyOffset();
        while (cursor.hasNext()) {
            for (int i = 0; i < count; i++) {
                finalRows.getQuick(i).clear();
            }
            int n = 0;
            do {
                final long hash = switch (singleKeyType) {
                    case ColumnType.INT, ColumnType.SYMBOL -> Hash.hashInt64(record.getInt(keyOffset));
                    case ColumnType.LONG -> Hash.hashLong64(record.getLong(keyOffset));
                    default -> record.keyHashCode();
                };
                finalRows.getQuick(partition(hash)).add(record.getRowId());
            } while (++n < BatchRuntime.BATCH_ROW_COUNT && cursor.hasNext());
            circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottled();
            tasks.run(count);
        }
        Misc.freeObjListAndClear(destinations);
        for (int i = 0; i < count; i++) {
            partials.getQuick(i).releaseMergedMaps();
        }
    }

    private void aggregate(int i) {
        final AggregateState state = partials.getQuick(i).getState();
        final TaskInput task = taskInputs.getQuick(i);
        if (batch == null) {
            state.publishGroups(destinations.getQuick(i), finalRows.getQuick(i));
        } else if (waits == null) {
            task.update(state);
        } else {
            final PartitionWait wait = waits.getQuick(i);
            if (wait.complete || canSuspend && wait.pending != null && wait.pending.getReason() == FiberWaitCoordinator.REASON_NONE) {
                return;
            }
            wait.pending = Misc.free(wait.pending);
            final TaskWait.Sink previous = TaskWait.enter(canSuspend ? wait : null);
            try {
                task.update(state);
                wait.complete = true;
            } catch (QueryPendingException pending) {
                if (wait.pending == null) {
                    throw pending;
                }
            } finally {
                TaskWait.enter(previous);
            }
        }
    }

    private @Nullable Throwable releasePartitions(@Nullable Throwable failure) {
        failure = Misc.freeBestEffort(failure, progress);
        if (waits != null) {
            for (int i = 0, n = waits.size(); i < n; i++) {
                final PartitionWait wait = waits.getQuick(i);
                final TaskWait pending = wait.pending;
                wait.pending = null;
                failure = Misc.freeBestEffort(failure, pending);
            }
        }
        failure = Misc.freeObjListBestEffort(failure, destinations);
        destinations.clear();
        failure = Misc.freeBestEffort(failure, partitions);
        for (int i = 0, n = partials.size(); i < n; i++) {
            failure = partials.getQuick(i).release(failure);
            failure = taskInputs.getQuick(i).release(failure);
            failure = Misc.freeBestEffort(failure, finalRows.getQuick(i));
        }
        batch = null;
        input = null;
        return failure;
    }

    private int partition(long hash) {
        return BatchKeyPartitions.partitionOf(hash, partials.size());
    }

    /**
     * Lists the rows of the batch by partition, in row order, up to the first row whose key fails, and selects each
     * partition's rows for its task.
     */
    private void partitionRows(BatchView input, int count) {
        for (int i = 0; i < count; i++) {
            if (waits != null) {
                waits.getQuick(i).complete = false;
            }
            taskInputs.getQuick(i).clear();
        }
        keyFailure.clear();
        record.of(input);
        final int size = input.getRowCount();
        partitions.clear();
        partitions.ensureCapacity(size);
        partitions.setPos(size);
        final long partitionIds = partitions.getAddress();
        Arrays.fill(partitionSizes, 0);
        int row = 0;
        try {
            if (singleKeyType == ColumnType.INT || singleKeyType == ColumnType.SYMBOL) {
                final long values = input.getColumn(singleKeyColumn).contiguousAddress(2);
                if (values != 0) {
                    for (; row < size; row++) {
                        countRow(partitionIds, row, Hash.hashInt64(Unsafe.getInt(values + ((long) row << 2))), count);
                    }
                } else {
                    for (; row < size; row++) {
                        record.setRow(row);
                        countRow(partitionIds, row, Hash.hashInt64(record.getInt(singleKeyColumn)), count);
                    }
                }
            } else if (singleKeyType == ColumnType.LONG) {
                final long values = input.getColumn(singleKeyColumn).contiguousAddress(3);
                if (values != 0) {
                    for (; row < size; row++) {
                        countRow(partitionIds, row, Hash.hashLong64(Unsafe.getLong(values + ((long) row << 3))), count);
                    }
                } else {
                    for (; row < size; row++) {
                        record.setRow(row);
                        countRow(partitionIds, row, Hash.hashLong64(record.getLong(singleKeyColumn)), count);
                    }
                }
            } else {
                // The owner has exclusive use of each map until it dispatches the workers.
                final AggregateState state = partials.getQuick(0).getState();
                for (; row < size; row++) {
                    record.setRow(row);
                    countRow(partitionIds, row, state.hashKey(record), count);
                }
            }
            keyFailedRow = Integer.MAX_VALUE;
        } catch (RuntimeException e) {
            BatchOperator.checkRowError(e);
            keyFailure.setError(e);
            keyFailedRow = row;
        }
        // The first pass gave each partition its exact size. The second scatters indexes in input order,
        // so each worker sees its groups in the order of a serial aggregate.
        for (int i = 0; i < count; i++) {
            final BatchMapping selected = taskInputs.getQuick(i).rows;
            selected.ensureCapacity(partitionSizes[i]);
            selected.setPos(partitionSizes[i]);
            partitionWrites[i] = selected.getAddress();
        }
        for (int r = 0; r < row; r++) {
            final int partition = Unsafe.getInt(partitionIds + ((long) r << 2));
            Unsafe.putInt(partitionWrites[partition], r);
            partitionWrites[partition] += Integer.BYTES;
        }
        for (int i = 0; i < count; i++) {
            taskInputs.getQuick(i).select(input);
        }
    }

    private void countRow(long partitionIds, int row, long hash, int count) {
        final int partition = BatchKeyPartitions.partitionOf(hash, count);
        partitionSizes[partition]++;
        Unsafe.putInt(partitionIds + ((long) row << 2), partition);
    }

    /**
     * The input of one partition's task: the rows of the batch in the partition, selected as a view of the batch with
     * symbol tables of the task's own, through which its functions read too, since a symbol table caches the values it
     * reads and the tasks run concurrently; the rows of the groups the rows created; the failure of an update at a row;
     * and the place of the first row of the batch among the partition's rows, by which the aggregates that compare the
     * order of the rows of a group order them.
     */
    private static final class TaskInput extends GroupPartitionInput {
        private final AsyncQueryErrorState failure = new AsyncQueryErrorState();
        private final DirectIntList newKeys = new DirectIntList(16, MemoryTag.NATIVE_DEFAULT, true);
        private int failedRow;
        private long rowIdLo;

        TaskInput(RecordMetadata metadata) {
            super(metadata);
        }

        void clear() {
            rows.clear();
            newKeys.clear();
            failure.clear();
        }

        @Override
        void open(SymbolTableSource input, SqlExecutionContext context) {
            super.open(input, context);
            rowIdLo = 0;
            newKeys.setMemoryTracker(context.getMemoryTracker());
            newKeys.reopen();
        }

        @Override
        @Nullable Throwable release(@Nullable Throwable failure) {
            return Misc.freeBestEffort(super.release(failure), newKeys);
        }

        /**
         * Adds the partition's rows of the batch to the groups of {@code state}, recording the failure of a row.
         */
        void update(AggregateState state) {
            if (rows.size() == 0) {
                return;
            }
            try {
                state.aggregate(view, 0, view.getRowCount(), rowIdLo, newKeys);
            } catch (RuntimeException e) {
                BatchOperator.checkRowError(e);
                failure.setError(e);
                failedRow = rows.get(state.getFailedRow());
            }
        }
    }

    private final class PartitionWait implements TaskWait.Sink {
        private boolean complete;
        private TaskWait pending;

        @Override
        public void accept(TaskWait pending) {
            this.pending = pending;
            pending.arm(progress.signaller());
        }
    }
}
