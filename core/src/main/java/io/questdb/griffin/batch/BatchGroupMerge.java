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

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.map.Map;
import io.questdb.cairo.map.MapKey;
import io.questdb.cairo.map.MapRecord;
import io.questdb.cairo.map.MapRecordCursor;
import io.questdb.cairo.map.MapValue;
import io.questdb.cairo.map.Unordered4Map;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.batch.kernel.AggregateKernels;
import io.questdb.std.DirectLongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import org.jetbrains.annotations.Nullable;

import java.util.function.ObjIntConsumer;

/** Merges each hash shard independently across drivers. */
final class BatchGroupMerge implements QuietCloseable, Unordered4Map.CountResizeTasks {
    // every driver partitions its groups by this count, so equal keys meet in one partition whatever the workers
    static final int SHARD_COUNT = 16;
    private static final int DENSE_COUNTS = 3;
    private static final int DENSE_DIRECTORY = 4;
    private static final int MERGE = 1;
    private static final int PUBLISH = 2;
    private static final int RESIZE_COUNTS = 5;
    private static final int SPLIT = 0;
    private final ObjList<MapRecordCursor> cursors = new ObjList<>();
    private final int maxWorkers;
    private final ObjList<Map> merged = new ObjList<>();
    private final ObjList<BatchPartialAggregate> openPartials = new ObjList<>();
    private final ObjList<BatchPartialAggregate> partials;
    private final @Nullable ObjList<Map> resultShards;
    private final ObjList<DirectLongList> rows = new ObjList<>();
    private final BatchPartitionTasks tasks;
    private long denseBase;
    private long denseSize;
    private SqlExecutionCircuitBreaker breaker;
    private int phase;
    private ObjIntConsumer<SqlExecutionCircuitBreaker> resizePart;
    private @Nullable Unordered4Map rowCounts;
    private int threshold;
    private int workers;

    /**
     * Reads {@code partials}, the partial states of the drivers of the execution, which a group merge reads once the
     * execution built them all: the partials of a segment that the plan describes join the list as the execution
     * builds its drivers. {@code maxWorkers}: the drivers of the execution, which bound the tasks that split, merge and
     * publish at the same time, as many as the partials at most.
     */
    BatchGroupMerge(ObjList<BatchPartialAggregate> partials, boolean preserveOrder, int maxWorkers) {
        assert maxWorkers > 0;
        this.partials = partials;
        this.maxWorkers = maxWorkers;
        resultShards = preserveOrder ? null : new ObjList<>(SHARD_COUNT);
        tasks = new BatchPartitionTasks(maxWorkers, this::run);
        merged.setAll(SHARD_COUNT, null);
        if (preserveOrder) {
            for (int i = 0; i < SHARD_COUNT; i++) {
                rows.add(new DirectLongList(16, MemoryTag.NATIVE_DEFAULT, true));
            }
        }
    }

    @Override
    public void close() {
        tasks.release();
        rowCounts = null;
        openPartials.clear();
        Misc.freeObjListAndClear(cursors);
        if (resultShards != null) {
            resultShards.clear();
        }
        Misc.freeObjListAndKeepObjects(rows);
        for (int i = 0; i < SHARD_COUNT; i++) {
            merged.setQuick(i, null);
        }
    }

    void merge(AggregateState target) {
        for (int i = 0; i < partials.size(); i++) {
            final BatchPartialAggregate partial = partials.getQuick(i);
            if (partial.isOpen()) {
                openPartials.add(partial);
            }
        }
        phase = SPLIT;
        runTasks(openPartials.size(), workers);
        // The gather has registered every key. Equal keys belong to one shard, whose task alone updates their counts.
        rowCounts = resultShards == null ? target.rowCountDirectory() : null;
        phase = MERGE;
        // a merging task merges values with the state of the partial its index names
        runTasks(SHARD_COUNT, Math.min(openPartials.size(), workers));
        if (resultShards != null) {
            for (int i = 0; i < SHARD_COUNT; i++) {
                final Map shard = merged.getQuick(i);
                if (shard != null) {
                    resultShards.add(shard);
                }
            }
            target.useMergedShards(resultShards);
            return;
        }
        if (rowCounts == null) {
            publish(target);
        } else {
            for (int i = 0; i < openPartials.size(); i++) {
                if (openPartials.getQuick(i).hasDenseCounts()) {
                    phase = useDenseDirectory(openPartials.getQuick(i)) ? DENSE_DIRECTORY : DENSE_COUNTS;
                    runTasks(SHARD_COUNT, Math.min(openPartials.size(), workers));
                    break;
                }
            }
        }
        rowCounts = null;
        for (int i = 0; i < partials.size(); i++) {
            partials.getQuick(i).releaseMergedMaps();
        }
    }

    void bindCountResize(@Nullable Unordered4Map directory) {
        if (directory != null) {
            directory.setCountResizeTasks(workers > 1 ? this : null);
        }
    }

    @Override
    public void resize(int parts, ObjIntConsumer<SqlExecutionCircuitBreaker> copy) {
        phase = RESIZE_COUNTS;
        resizePart = copy;
        try {
            runTasks(parts, workers);
        } finally {
            resizePart = null;
        }
    }

    void open(SqlExecutionContext context) {
        final CairoConfiguration configuration = context.getCairoEngine().getConfiguration();
        threshold = configuration.getGroupByShardingThreshold();
        workers = Math.min(partials.size(), maxWorkers);
        breaker = context.getCircuitBreaker();
        tasks.open(context);
        for (int i = 0, n = rows.size(); i < n; i++) {
            rows.getQuick(i).setMemoryTracker(context.getMemoryTracker());
        }
    }

    boolean shouldSplit(AggregateState target) {
        long cardinality = 0;
        long groups = 0;
        for (int i = 0; i < partials.size(); i++) {
            final BatchPartialAggregate partial = partials.getQuick(i);
            cardinality += partial.functionCardinality();
            if (resultShards != null) {
                groups += partial.unmergedGroupCount();
            }
        }
        return isOverShardingThreshold(resultShards != null ? groups : target.getGroupCount(), cardinality, threshold);
    }

    /**
     * Legacy's sharding trigger: more groups than the threshold, or more values in the aggregates' per-group sets than
     * ten times it.
     */
    static boolean isOverShardingThreshold(long groups, long cardinality, int threshold) {
        return groups > threshold || cardinality > 10L * threshold;
    }

    private static void addCounts(Unordered4Map destination, Map source, int keyColumn, SqlExecutionCircuitBreaker breaker) {
        final MapRecordCursor cursor = source.getCursor();
        final MapRecord record = cursor.getRecord();
        int rows = 0;
        while (cursor.hasNext()) {
            if ((rows++ & 255) == 0) {
                breaker.statefulThrowExceptionIfTrippedTimeThrottled();
            }
            final long address = destination.findValueAddress(record.getInt(keyColumn));
            if (address == 0) {
                throw CairoException.critical(0).put("partial row count key is missing from the aggregate directory");
            }
            AggregateKernels.CountStar.addRows(address, record.getLong(0));
        }
    }

    private long denseCount(int key) {
        final long index = (long) key - denseBase;
        if (index < 0 || index >= denseSize) {
            return 0;
        }
        long count = 0;
        for (int i = 0; i < openPartials.size(); i++) {
            count += openPartials.getQuick(i).denseCountAt(index);
        }
        return count;
    }

    private boolean useDenseDirectory(BatchPartialAggregate first) {
        denseBase = first.denseCountBase();
        denseSize = first.denseCountSize();
        if (rowCounts.size() > denseSize) {
            return false;
        }
        int sources = 0;
        for (int i = 0; i < openPartials.size(); i++) {
            final BatchPartialAggregate partial = openPartials.getQuick(i);
            if (partial.hasDenseCounts()) {
                if (partial.denseCountBase() != denseBase || partial.denseCountSize() != denseSize) {
                    return false;
                }
                sources++;
            }
        }
        // The existing plan visits every cell of each compact source and hashes the nonzero keys.
        return rowCounts.getKeyCapacity() <= denseSize * sources;
    }

    private void mergeShard(int shard, AggregateState state, SqlExecutionCircuitBreaker breaker) {
        Map destination = null;
        for (int i = 0; i < openPartials.size(); i++) {
            final Map source = openPartials.getQuick(i).shard(shard);
            if (source != null && source.isOpen()) {
                breaker.statefulThrowExceptionIfTrippedTimeThrottled();
                if (rowCounts != null) {
                    addCounts(rowCounts, source, state.getKeyOffset(), breaker);
                    source.close();
                } else if (destination == null) {
                    destination = source;
                } else {
                    state.mergeShard(destination, source, breaker);
                    source.close();
                }
            }
        }
        merged.setQuick(shard, destination);
    }

    private void publish(AggregateState target) {
        for (int i = 0; i < SHARD_COUNT; i++) {
            cursors.add(target.newGroupCursor());
            rows.getQuick(i).reopen();
        }
        phase = PUBLISH;
        final MapRecordCursor cursor = target.groupCursor();
        final MapRecord record = cursor.getRecord();
        final int limit = Math.max(1024, BatchRuntime.BATCH_ROW_COUNT);
        while (cursor.hasNext()) {
            for (int i = 0; i < SHARD_COUNT; i++) {
                rows.getQuick(i).clear();
            }
            int count = 0;
            do {
                rows.getQuick(BatchKeyPartitions.partitionOf(record.keyHashCode(), SHARD_COUNT)).add(record.getRowId());
            } while (++count < limit && cursor.hasNext());
            breaker.statefulThrowExceptionIfTrippedTimeThrottled();
            runTasks(SHARD_COUNT, workers);
        }
    }

    private void publishShard(int shard, SqlExecutionCircuitBreaker breaker) {
        final Map map = merged.getQuick(shard);
        final DirectLongList ids = rows.getQuick(shard);
        final MapRecordCursor cursor = cursors.getQuick(shard);
        final MapRecord result = cursor.getRecord();
        for (int i = 0; i < ids.size(); i++) {
            if ((i & 255) == 0) {
                breaker.statefulThrowExceptionIfTrippedTimeThrottled();
            }
            cursor.recordAt(result, ids.get(i));
            final MapKey key = map.withKey();
            result.copyToKey(key);
            final MapValue value = key.findValue();
            assert value != null;
            final MapRecord source = map.getRecord();
            source.of(value.getStartAddress());
            source.copyValue(result.getValue());
        }
    }

    private void run(int item, int task) {
        final SqlExecutionCircuitBreaker breaker = tasks.breaker(task);
        switch (phase) {
            case RESIZE_COUNTS -> resizePart.accept(breaker, item);
            case SPLIT -> openPartials.getQuick(item).split(breaker);
            case MERGE -> mergeShard(item, openPartials.getQuick(task).getState(), breaker);
            case DENSE_DIRECTORY -> rowCounts.addLongValues(item, SHARD_COUNT, this::denseCount, breaker);
            case DENSE_COUNTS -> {
                for (int i = 0; i < openPartials.size(); i++) {
                    openPartials.getQuick(i).addDenseCounts(rowCounts, item, breaker);
                }
            }
            default -> publishShard(item, breaker);
        }
    }

    /**
     * Runs the work items {@code [0, items)} of the current phase on at most {@code taskBound} tasks at once.
     */
    private void runTasks(int items, int taskBound) {
        tasks.run(items, tasks.taskCount(Math.min(items, taskBound), 0));
    }
}
