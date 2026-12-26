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

package io.questdb.griffin.engine.table;

import io.questdb.cairo.ArrayColumnTypes;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ListColumnFilter;
import io.questdb.cairo.RecordChain;
import io.questdb.cairo.map.Map;
import io.questdb.cairo.sql.ExecutionCircuitBreaker;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.PageFrameMemoryRecord;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.StatefulAtom;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.cairo.sql.async.AsyncQueryProgressState;
import io.questdb.cairo.sql.async.PageFrameReduceTask;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.PerWorkerLockOwner;
import io.questdb.griffin.engine.PerWorkerLocks;
import io.questdb.griffin.engine.functions.GroupByFunction;
import io.questdb.griffin.engine.functions.PerWorkerFunctionList;
import io.questdb.griffin.engine.groupby.FlyweightPackedMapValue;
import io.questdb.griffin.engine.groupby.GroupByFunctionsUpdater;
import io.questdb.griffin.engine.groupby.GroupByFunctionsUpdaterFactory;
import io.questdb.griffin.engine.groupby.GroupByShardMerger;
import io.questdb.griffin.engine.groupby.GroupByUtils;
import io.questdb.griffin.engine.groupby.StreamGroupByMap;
import io.questdb.std.BytecodeAssembler;
import io.questdb.std.DirectLongList;
import io.questdb.std.IntList;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.TestOnly;

import static io.questdb.griffin.engine.table.GroupByMapFragment.NUM_SHARDS;

public class AsyncStreamGroupByAtom implements StatefulAtom, PerWorkerLockOwner, GroupByShardMerger {
    private static final long DEFAULT_RESULT_BYTE_BUDGET = 128L * 1024 * 1024;
    // The span flags of a frame's segments, see frameSegments.
    private static final long FIRST_KEY_IN_SPAN = 1;
    private static final long LAST_KEY_IN_SPAN = 2;
    private static final long MIN_UNKEYED_FRAME_BYTES = 64L * Long.BYTES;
    private static final int RESUME_HI = 1;
    private static final int RESUME_LO = 0;
    private static final int RESUME_STRIDE = 2;
    private static final int SEGMENT_COUNT = 0;
    private static final int SEGMENT_FIRST_KEY = 1;
    private static final int SEGMENT_LAST_KEY = 2;
    private static final int SEGMENT_SPAN_FLAGS = 3;
    private static final int SEGMENT_STRIDE = 4;
    private final int[] batchColumnIndexes;
    private final StreamGroupByMap collectorMap;
    private final CairoConfiguration configuration;
    // The merged shards of the span maps of a bucket, from its close to its emission.
    private final ObjList<Map> destShards = new ObjList<>();
    private final AsyncFilterContext filterContext;
    // A frame's segments, by frame index modulo the reduce queue capacity, from its reduce to its collection.
    private final ObjList<RecordChain> frameRecords;
    // Remaining [lo, hi) row slice of a frame that paused at its per-frame byte budget, by frame index modulo capacity.
    private final long[] frameResume;
    // A frame's segments as its reduce found them, by frame index modulo the reduce queue capacity: their count, the
    // first and the last key, and whether those keys went to span maps. The frame's completion mark publishes them.
    private final long[] frameSegments;
    private final ObjList<DirectLongList> frameValues;
    private final ObjList<GroupByFunction> groupByFunctions;
    private final int initialDispatchLimit;
    private final boolean isDescending;
    private final Function keyFunction;
    private final int keyFunctionIndex;
    private final ObjList<Function> keyFunctions;
    private final PerWorkerLocks locks;
    private final ObjList<StreamGroupByMap> mergeSources = new ObjList<>();
    private final DirectLongList ownerBatchRows;
    private final StreamGroupByMap ownerMap;
    private final ObjList<DirectLongList> perWorkerBatchRows;
    private final ObjList<ObjList<GroupByFunction>> perWorkerFunctions;
    private final ObjList<ObjList<Function>> perWorkerKeys;
    private final ObjList<StreamGroupByMap> perWorkerMaps;
    private final ObjList<GroupByFunctionsUpdater> perWorkerUpdaters;
    private final ObjList<FlyweightPackedMapValue> perWorkerValues;
    private final AsyncQueryProgressState progressState = new AsyncQueryProgressState();
    private final SpanMapMerger spanMapMerger = new SpanMapMerger();
    // The span maps by lane. A frame aggregates the segments that span its bucket into the maps of its lane, frame
    // index modulo the lane count, whichever thread reduces it. The sequence reduces the frames of a lane one at a
    // time and in order, so a lane adds up the same rows in the same order on every run, and so does the merge of
    // the lanes: floating-point sums come out the same however the workers share the frames. There are as many lanes as
    // threads that reduce frames, the workers and the owner. A worker that ends a frame reduces the next frame of its
    // lane itself, see PageFrameSequence.stagedTasks, so a lane does not wait for the owner to dispatch its frames.
    private final ObjList<SpanMaps> spanMaps;
    private final ArrayColumnTypes stateTypes;
    private final GroupByFunctionsUpdater updater;
    private final FlyweightPackedMapValue value;
    private final int workerWindow;
    private volatile long lastFrameDecodeBytes;
    private volatile long lastFrameDecodeRowCount;
    private long lastFrameResultBytes;
    private long lastFrameRowCount;
    private MemoryTracker memoryTracker;
    // The frame index the owner thread is currently waiting to collect; only this frame may stay pinned on slot -1.
    private int ownerExpectedFrameIndex = -1;
    private int ownerPinnedFrameIndex = -1;
    private PageFrameMemoryRecord ownerPinnedRecord;
    private DirectLongList ownerPinnedRows;
    private PageFrameReduceTask ownerPinnedTask;
    private boolean ownerPinnedUsesTaskMemory;
    private int shardMergeCount;
    private int spanMapMergeCount;
    private volatile long workerFrameByteBudget = Long.MAX_VALUE;

    public AsyncStreamGroupByAtom(
            CairoConfiguration configuration,
            BytecodeAssembler asm,
            RecordMetadata baseMetadata,
            ListColumnFilter columnFilter,
            ArrayColumnTypes keyTypes,
            ArrayColumnTypes valueTypes,
            int streamKeyIndex,
            Function keyFunction,
            ObjList<Function> keyFunctions,
            ObjList<ObjList<Function>> perWorkerKeys,
            ObjList<GroupByFunction> groupByFunctions,
            ObjList<ObjList<GroupByFunction>> perWorkerFunctions,
            @NotNull AsyncFilterResources filterResources,
            int workerCount,
            boolean isDescending,
            int initialDispatchLimit,
            int maxDispatchLimit
    ) {
        this.configuration = configuration;
        this.initialDispatchLimit = initialDispatchLimit;
        this.workerWindow = Math.max(1, workerCount + 1);
        this.keyFunction = keyFunction;
        this.isDescending = isDescending;
        this.keyFunctions = keyFunctions;
        this.perWorkerKeys = perWorkerKeys;
        this.groupByFunctions = groupByFunctions;
        this.perWorkerFunctions = perWorkerFunctions;
        try {
            this.keyFunctionIndex = streamKeyIndex - columnFilter.getColumnCount();
            this.frameRecords = new ObjList<>(maxDispatchLimit);
            this.frameRecords.setPos(maxDispatchLimit);
            this.frameResume = new long[maxDispatchLimit * RESUME_STRIDE];
            this.frameSegments = new long[maxDispatchLimit * SEGMENT_STRIDE];
            this.frameValues = new ObjList<>(maxDispatchLimit);
            this.frameValues.setPos(maxDispatchLimit);
            filterContext = filterResources.getFilter() == null
                    ? null
                    : new AsyncFilterContext(configuration, filterResources, workerCount, workerCount, 0, 0);
            stateTypes = new ArrayColumnTypes().addAll(valueTypes);
            stateTypes.add(keyFunction.getType());
            batchColumnIndexes = new int[groupByFunctions.size()];
            for (int i = 0; i < batchColumnIndexes.length; i++) {
                batchColumnIndexes[i] = AsyncGroupByNotKeyedRecordCursorFactory.computeBatchColumnIndex(groupByFunctions.getQuick(i), baseMetadata);
            }
            locks = new PerWorkerLocks(configuration, workerCount);
            final Class<? extends GroupByFunctionsUpdater> updaterClass = GroupByFunctionsUpdaterFactory.getInstanceClass(asm, groupByFunctions.size());
            updater = GroupByFunctionsUpdaterFactory.getInstance(updaterClass, groupByFunctions);
            value = new FlyweightPackedMapValue(stateTypes);
            perWorkerValues = new ObjList<>(workerCount);
            perWorkerUpdaters = new ObjList<>(workerCount);
            for (int i = 0; i < workerCount; i++) {
                perWorkerValues.add(new FlyweightPackedMapValue(stateTypes));
                perWorkerUpdaters.add(perWorkerFunctions == null ? updater
                        : GroupByFunctionsUpdaterFactory.getInstance(updaterClass, perWorkerFunctions.getQuick(i)));
            }
            if (keyTypes.getColumnCount() > 1) {
                final int batchSize = configuration.getGroupByBatchSize();
                ownerBatchRows = new DirectLongList(batchSize, MemoryTag.NATIVE_DEFAULT, true);
                perWorkerBatchRows = new ObjList<>(workerCount);
                for (int i = 0; i < workerCount; i++) {
                    perWorkerBatchRows.add(new DirectLongList(batchSize, MemoryTag.NATIVE_DEFAULT, true));
                }
                ownerMap = new StreamGroupByMap(configuration, asm, baseMetadata, columnFilter, keyTypes, valueTypes,
                        streamKeyIndex, keyFunctions, groupByFunctions, updater, null);
                collectorMap = new StreamGroupByMap(configuration, asm, baseMetadata, columnFilter, keyTypes, valueTypes,
                        streamKeyIndex, keyFunctions, groupByFunctions, updater, ownerMap);
                perWorkerMaps = new ObjList<>(workerCount);
                spanMaps = new ObjList<>(workerCount + 1);
                for (int i = 0; i <= workerCount; i++) {
                    spanMaps.add(new SpanMaps(ownerMap));
                }
                for (int i = 0; i < workerCount; i++) {
                    final StreamGroupByMap map = new StreamGroupByMap(configuration, asm, baseMetadata, columnFilter, keyTypes,
                            valueTypes, streamKeyIndex, perWorkerKeys == null ? keyFunctions : perWorkerKeys.getQuick(i),
                            getFunctions(i), getUpdater(i), ownerMap);
                    perWorkerMaps.add(map);
                }
            } else {
                ownerBatchRows = null;
                perWorkerBatchRows = null;
                ownerMap = collectorMap = null;
                perWorkerMaps = null;
                spanMaps = null;
            }
        } catch (Throwable th) {
            Misc.free(this, th);
            throw th;
        }
    }

    @Override
    public void clear() {
        releaseOwnerPinnedFrame();
        ownerExpectedFrameIndex = -1;
        lastFrameDecodeBytes = 0;
        lastFrameDecodeRowCount = 0;
        lastFrameResultBytes = 0;
        lastFrameRowCount = 0;
        workerFrameByteBudget = Long.MAX_VALUE;
        releaseAllResults();
        Throwable th = closeMaps(null);
        th = Misc.clearBestEffort(th, filterContext);
        th = cursorClosedBestEffort(th, groupByFunctions);
        th = cursorClosedBestEffort(th, keyFunctions);
        Misc.clearObjList(groupByFunctions);
        if (perWorkerFunctions != null) {
            for (int i = 0, n = perWorkerFunctions.size(); i < n; i++) {
                final ObjList<GroupByFunction> workerFunctions = perWorkerFunctions.getQuick(i);
                th = cursorClosedBestEffort(th, workerFunctions);
                PerWorkerFunctionList.clear(workerFunctions);
            }
        }
        if (perWorkerKeys != null) {
            for (int i = 0, n = perWorkerKeys.size(); i < n; i++) {
                th = cursorClosedBestEffort(th, perWorkerKeys.getQuick(i));
            }
        }
        CairoException.rethrowCleanupFailure(th);
    }

    @Override
    public void close() {
        Throwable th = Misc.freeObjListBestEffort(null, keyFunctions);
        th = Misc.freeBestEffort(th, filterContext);
        th = closeMaps(th);
        th = Misc.freeObjListBestEffort(th, frameRecords);
        th = Misc.freeObjListBestEffort(th, frameValues);
        th = PerWorkerFunctionList.closePerWorker(th, perWorkerKeys);
        th = PerWorkerFunctionList.closePerWorker(th, perWorkerFunctions);
        CairoException.rethrowCleanupFailure(th);
    }

    // The span map of the frame's lane for the bucket. The slot of the reducing thread fills in the empty value of a
    // map it opens.
    public StreamGroupByMap acquireSpanMap(int frameIndex, int slot, long key) {
        return spanMaps.getQuick(frameIndex % spanMaps.size()).acquire(configuration, memoryTracker, key, getUpdater(slot));
    }

    public void closeShardMerge() {
        mergeSources.clear();
    }

    public int[] getBatchColumnIndexes() {
        return batchColumnIndexes;
    }

    public StreamGroupByMap getCollectorMap() {
        return collectorMap;
    }

    public AsyncFilterContext getFilterContext() {
        return filterContext;
    }

    // A LIMIT that the first frame satisfies keeps the small window, which holds a frame for each worker and the owner.
    public int getDispatchLimit(int collectedFrameCount) {
        return getDispatchLimit(collectedFrameCount, 0);
    }

    public int getDispatchLimit(int collectedFrameCount, long nextFrameRows) {
        final int maxDispatchLimit = frameRecords.size();
        final boolean chunking = isChunkingEnabled();
        final int smallWindow = Math.min(initialDispatchLimit, maxDispatchLimit);
        // Under an active memory limit, bound wave 0 by workerWindow (workerCount + 1) and later waves by
        // 2 * workerWindow even when sqlParallelFilterDispatchLimit is Integer.MAX_VALUE, so each frame keeps a large
        // byte budget instead of dividing the budget across 64-256 idle queue slots.
        final int limitedWave0Window = Math.min(smallWindow, workerWindow);
        final int limitedMaxWindow = Math.min(maxDispatchLimit, workerWindow * 2);
        final int windowCap = collectedFrameCount == 0
                ? (chunking ? limitedWave0Window : smallWindow)
                : (chunking ? (lastFrameResultBytes == 0 ? limitedWave0Window : limitedMaxWindow) : maxDispatchLimit);
        int memoryCap = maxDispatchLimit;
        if (chunking) {
            final long minFrameBytes = getMinFrameBytes();
            memoryCap = (int) Math.max(1L, Math.min(maxDispatchLimit, getResultByteBudget() / minFrameBytes));
        }
        if (lastFrameResultBytes > 0) {
            final long budget = getResultByteBudget();
            final long estimatedFrameBytes = scaleBytes(lastFrameResultBytes, lastFrameRowCount, nextFrameRows, budget);
            memoryCap = Math.min(memoryCap, (int) Math.max(1L, Math.min(maxDispatchLimit, budget / Math.max(1L, estimatedFrameBytes))));
        }
        final long limit = getMemoryLimit();
        final long decodeBytes = lastFrameDecodeBytes;
        if (limit > 0 && decodeBytes > 0) {
            final long decodeBudget = Math.max(1L, limit / 2);
            final long estimatedDecodeBytes = scaleBytes(decodeBytes, lastFrameDecodeRowCount, nextFrameRows, decodeBudget);
            memoryCap = Math.min(memoryCap, (int) Math.max(1L, Math.min(maxDispatchLimit, decodeBudget / Math.max(1L, estimatedDecodeBytes))));
        }
        return Math.max(1, Math.min(windowCap, memoryCap));
    }

    public long getLastFrameDecodeBytes() {
        return lastFrameDecodeBytes;
    }

    public long getOwnerChunkByteBudget(int effectiveInFlight) {
        if (!isChunkingEnabled()) {
            return Long.MAX_VALUE;
        }
        return Math.max(1L, getResultByteBudget() / Math.max(1, effectiveInFlight));
    }

    public int getOwnerExpectedFrameIndex() {
        return ownerExpectedFrameIndex;
    }

    public PageFrameMemoryRecord getOwnerPinnedRecord() {
        return ownerPinnedRecord;
    }

    public DirectLongList getOwnerPinnedRows() {
        return ownerPinnedRows;
    }

    public PageFrameReduceTask getOwnerPinnedTask() {
        return ownerPinnedTask;
    }

    public long getResultByteBudget() {
        final long limit = getMemoryLimit();
        if (limit > 0) {
            return Math.min(DEFAULT_RESULT_BYTE_BUDGET, Math.max(1L, limit / 4));
        }
        return DEFAULT_RESULT_BYTE_BUDGET;
    }

    public long getWorkerFrameByteBudget() {
        return workerFrameByteBudget;
    }

    public boolean isChunkingEnabled() {
        final long limit = getMemoryLimit();
        return limit > 0 && getResultByteBudget() >= getMinFrameBytes();
    }

    public boolean isOwnerFramePinned(int frameIndex) {
        return ownerPinnedFrameIndex == frameIndex;
    }

    public void pinOwnerFrame(
            int frameIndex,
            PageFrameReduceTask task,
            PageFrameMemoryRecord record,
            DirectLongList rows,
            boolean usesTaskMemory
    ) {
        assert ownerPinnedFrameIndex == -1 : "previous owner frame still pinned: " + ownerPinnedFrameIndex;
        ownerPinnedFrameIndex = frameIndex;
        ownerPinnedTask = task;
        ownerPinnedRecord = record;
        ownerPinnedRows = rows;
        ownerPinnedUsesTaskMemory = usesTaskMemory;
    }

    public void recordFrameDecodeBytes(long decodeBytes, long frameRowCount) {
        if (decodeBytes > 0) {
            lastFrameDecodeRowCount = frameRowCount;
            lastFrameDecodeBytes = decodeBytes;
        }
    }

    public void releaseOwnerPinnedFrame() {
        if (ownerPinnedFrameIndex >= 0) {
            final PageFrameReduceTask task = ownerPinnedTask;
            final boolean usesTaskMemory = ownerPinnedUsesTaskMemory;
            ownerPinnedFrameIndex = -1;
            ownerPinnedTask = null;
            ownerPinnedRecord = null;
            ownerPinnedRows = null;
            ownerPinnedUsesTaskMemory = false;
            if (usesTaskMemory) {
                if (task != null) {
                    task.releaseFrameMemory();
                }
            } else if (filterContext != null) {
                filterContext.getMemoryPool(-1).releaseDecodedFrameBuffers();
            }
        }
    }

    public void setOwnerExpectedFrameIndex(int frameIndex) {
        ownerExpectedFrameIndex = frameIndex;
    }

    // Once a single frame exceeds the result byte budget, parallelism is 1 anyway; running on the owner thread keeps
    // the frame pinned across chunks without re-filtering or re-decoding.
    public boolean shouldRunOwnerLocal() {
        return isChunkingEnabled() && lastFrameResultBytes > getResultByteBudget();
    }

    public void updateWorkerFrameByteBudget(int effectiveInFlight) {
        if (!isChunkingEnabled()) {
            workerFrameByteBudget = Long.MAX_VALUE;
            return;
        }
        workerFrameByteBudget = Math.max(1L, getResultByteBudget() / Math.max(1, effectiveInFlight));
    }

    public void clearFrameResults(int frameIndex) {
        final int slot = frameIndex % frameRecords.size();
        final DirectLongList values = frameValues.getQuick(slot);
        if (values != null) {
            values.clear();
        }
        final RecordChain records = frameRecords.getQuick(slot);
        if (records != null) {
            records.clear();
        }
    }

    public void clearResumeRange(int frameIndex) {
        final int offset = getResumeOffset(frameIndex);
        frameResume[offset + RESUME_LO] = 0;
        frameResume[offset + RESUME_HI] = 0;
    }

    public long getResumeHi(int frameIndex) {
        return frameResume[getResumeOffset(frameIndex) + RESUME_HI];
    }

    public long getResumeLo(int frameIndex) {
        return frameResume[getResumeOffset(frameIndex) + RESUME_LO];
    }

    public boolean hasMoreRows(int frameIndex) {
        final int offset = getResumeOffset(frameIndex);
        return frameResume[offset + RESUME_LO] < frameResume[offset + RESUME_HI];
    }

    public long measureFrameResultBytes(int frameIndex) {
        final int slot = frameIndex % frameRecords.size();
        long bytes = 0;
        final DirectLongList values = frameValues.getQuick(slot);
        if (values != null) {
            bytes += values.size() * Long.BYTES;
        }
        final RecordChain records = frameRecords.getQuick(slot);
        if (records != null) {
            bytes += records.getAppendOffset();
        }
        return bytes;
    }

    public void recordFrameResultBytes(long totalBytes, long frameRowCount) {
        if (totalBytes > 0) {
            lastFrameResultBytes = totalBytes;
            lastFrameRowCount = frameRowCount;
        }
    }

    public void setResumeRange(int frameIndex, long lo, long hi) {
        final int offset = getResumeOffset(frameIndex);
        frameResume[offset + RESUME_LO] = lo;
        frameResume[offset + RESUME_HI] = hi;
    }

    public ObjList<GroupByFunction> getFunctions(int slot) {
        return slot < 0 || perWorkerFunctions == null ? groupByFunctions : perWorkerFunctions.getQuick(slot);
    }

    public Function getKey(int slot) {
        return slot < 0 || perWorkerKeys == null || keyFunctionIndex < 0
                ? keyFunction : perWorkerKeys.getQuick(slot).getQuick(keyFunctionIndex);
    }

    public ObjList<Function> getKeyFunctions() {
        return keyFunctions;
    }

    // The lane count of the span maps, 0 when no frame aggregates into one.
    public int getLaneCount() {
        return spanMaps == null ? 0 : spanMaps.size();
    }

    public DirectLongList getBatchRows(int slot) {
        return slot < 0 ? ownerBatchRows : perWorkerBatchRows.getQuick(slot);
    }

    public StreamGroupByMap getMap(int slot) {
        return slot < 0 ? ownerMap : perWorkerMaps.getQuick(slot);
    }

    @Override
    public PerWorkerLocks getPerWorkerLocks() {
        return locks;
    }

    public int getSpanRowThreshold() {
        return configuration.getGroupByShardingThreshold();
    }

    @TestOnly
    public int getSpanMapKeyCapacity() {
        int capacity = 0;
        for (int i = 0, n = spanMaps.size(); i < n; i++) {
            capacity = Math.max(capacity, spanMaps.getQuick(i).getKeyCapacity());
        }
        return capacity;
    }

    @TestOnly
    public int getMergeShardKeyCapacity() {
        int capacity = 0;
        for (int i = 0, n = destShards.size(); i < n; i++) {
            capacity = Math.max(capacity, destShards.getQuick(i).getKeyCapacity());
        }
        return capacity;
    }

    @TestOnly
    public int getShardKeyCapacity() {
        int capacity = 0;
        for (int i = 0, n = spanMaps.size(); i < n; i++) {
            capacity = Math.max(capacity, spanMaps.getQuick(i).getShardKeyCapacity());
        }
        return capacity;
    }

    public long getFirstSegmentKey(int frameIndex) {
        return frameSegments[getSegmentOffset(frameIndex) + SEGMENT_FIRST_KEY];
    }

    public long getLastSegmentKey(int frameIndex) {
        return frameSegments[getSegmentOffset(frameIndex) + SEGMENT_LAST_KEY];
    }

    // The chain rows of a reduced frame, which its reduce filled through getResultRecords(PageFrameReduceTask).
    public RecordChain getResultRecords(int frameIndex) {
        return frameRecords.getQuick(frameIndex % frameRecords.size());
    }

    public RecordChain getResultRecords(PageFrameReduceTask task) {
        final int slot = task.getFrameIndex() % frameRecords.size();
        RecordChain records = frameRecords.getQuick(slot);
        if (records == null) {
            records = new RecordChain(ownerMap.getStateTypes(), null, configuration.getSqlSmallMapPageSize(), Integer.MAX_VALUE);
            frameRecords.setQuick(slot, records);
        }
        records.setMemoryTracker(task.getMemoryTracker());
        return records;
    }

    // The group values of a reduced frame, which its reduce filled through getResultValues(PageFrameReduceTask).
    public DirectLongList getResultValues(int frameIndex) {
        return frameValues.getQuick(frameIndex % frameValues.size());
    }

    public DirectLongList getResultValues(PageFrameReduceTask task) {
        final int slot = task.getFrameIndex() % frameValues.size();
        DirectLongList values = frameValues.getQuick(slot);
        if (values == null) {
            values = new DirectLongList(64, MemoryTag.NATIVE_FAST_MAP, true);
            frameValues.setQuick(slot, values);
        }
        values.setMemoryTracker(task.getMemoryTracker());
        return values;
    }

    public long getSegmentCount(int frameIndex) {
        return frameSegments[getSegmentOffset(frameIndex) + SEGMENT_COUNT];
    }

    public boolean isFirstSegmentKeyInSpan(int frameIndex) {
        return (frameSegments[getSegmentOffset(frameIndex) + SEGMENT_SPAN_FLAGS] & FIRST_KEY_IN_SPAN) != 0;
    }

    public boolean isLastSegmentKeyInSpan(int frameIndex) {
        return (frameSegments[getSegmentOffset(frameIndex) + SEGMENT_SPAN_FLAGS] & LAST_KEY_IN_SPAN) != 0;
    }

    public void setSegments(int frameIndex, long count, long firstKey, boolean isFirstKeyInSpan, long lastKey, boolean isLastKeyInSpan) {
        final int offset = getSegmentOffset(frameIndex);
        frameSegments[offset + SEGMENT_COUNT] = count;
        frameSegments[offset + SEGMENT_FIRST_KEY] = firstKey;
        frameSegments[offset + SEGMENT_LAST_KEY] = lastKey;
        frameSegments[offset + SEGMENT_SPAN_FLAGS] = (isFirstKeyInSpan ? FIRST_KEY_IN_SPAN : 0) | (isLastKeyInSpan ? LAST_KEY_IN_SPAN : 0);
    }

    @TestOnly
    public long getShardMergeKeyCapacity() {
        long capacity = 0;
        for (int i = 0, n = destShards.size(); i < n; i++) {
            capacity += destShards.getQuick(i).getKeyCapacity();
        }
        return capacity;
    }

    @TestOnly
    public int getShardMergeCount() {
        return shardMergeCount;
    }

    @TestOnly
    public int getSpanMapMergeCount() {
        return spanMapMergeCount;
    }

    @Override
    public AsyncQueryProgressState getProgressState() {
        return progressState;
    }

    public ArrayColumnTypes getStateTypes() {
        return stateTypes;
    }

    public GroupByFunctionsUpdater getUpdater(int slot) {
        return slot < 0 ? updater : perWorkerUpdaters.getQuick(slot);
    }

    public FlyweightPackedMapValue getValue(int slot) {
        return slot < 0 ? value : perWorkerValues.getQuick(slot);
    }

    @Override
    public void init(SymbolTableSource symbolTableSource, SqlExecutionContext executionContext) throws SqlException {
        memoryTracker = executionContext.getMemoryTracker();
        ownerExpectedFrameIndex = -1;
        lastFrameDecodeBytes = 0;
        lastFrameDecodeRowCount = 0;
        lastFrameResultBytes = 0;
        lastFrameRowCount = 0;
        updateWorkerFrameByteBudget(Math.min(Math.min(initialDispatchLimit, frameRecords.size()), workerWindow));
        if (filterContext != null) {
            filterContext.initFilters(symbolTableSource, executionContext);
        }
        Function.init(groupByFunctions, symbolTableSource, executionContext, null);
        Function.init(keyFunctions, symbolTableSource, executionContext, null);
        final boolean cloneSymbolTables = executionContext.getCloneSymbolTables();
        executionContext.setCloneSymbolTables(true);
        try {
            if (perWorkerFunctions != null) {
                for (int i = 0, n = perWorkerFunctions.size(); i < n; i++) {
                    PerWorkerFunctionList.init(perWorkerFunctions.getQuick(i), groupByFunctions, symbolTableSource, executionContext);
                }
            }
            if (perWorkerKeys != null) {
                for (int i = 0, n = perWorkerKeys.size(); i < n; i++) {
                    PerWorkerFunctionList.init(perWorkerKeys.getQuick(i), keyFunctions, symbolTableSource, executionContext);
                }
            }
        } finally {
            executionContext.setCloneSymbolTables(cloneSymbolTables);
        }
        if (ownerMap != null) {
            try {
                ownerMap.reopen(memoryTracker);
                collectorMap.reopen(memoryTracker);
                for (int i = 0, n = perWorkerMaps.size(); i < n; i++) {
                    perWorkerMaps.getQuick(i).reopen(memoryTracker);
                }
            } catch (Throwable th) {
                closeMaps(th);
                throw th;
            }
        }
    }

    public boolean isDescending() {
        return isDescending;
    }

    public int maybeAcquire(int workerId, boolean owner, SqlExecutionCircuitBreaker circuitBreaker) {
        return workerId == -1 && owner ? -1 : locks.acquireSlot(workerId, circuitBreaker);
    }

    @Override
    public int maybeAcquire(int carrierId, boolean owner, ExecutionCircuitBreaker circuitBreaker) {
        return carrierId == -1 && owner ? -1 : locks.acquireSlot(carrierId, circuitBreaker);
    }

    @Override
    public void mergeShard(int slotId, int shardIndex) {
        final Map dest = destShards.getQuick(shardIndex);
        // The frames of a bucket often repeat their keys, so the sum of the sources would reserve far too much.
        long size = 0;
        for (int i = 0, n = mergeSources.size(); i < n; i++) {
            size = Math.max(size, mergeSources.getQuick(i).getShards().getQuick(shardIndex).size());
        }
        // Otherwise one huge bucket makes every later bucket pay to clear and emit its slots.
        if (dest.getKeyCapacity() > StreamGroupByMap.SHRINK_RATIO * size) {
            dest.restoreInitialCapacity();
        }
        dest.clear();
        if (size > dest.getKeyCapacity()) {
            dest.setKeyCapacity((int) Math.min(size, Integer.MAX_VALUE));
        }
        final GroupByFunctionsUpdater updater = getUpdater(slotId);
        for (int i = 0, n = mergeSources.size(); i < n; i++) {
            final Map source = mergeSources.getQuick(i).getShards().getQuick(shardIndex);
            dest.merge(source, updater);
            source.close();
        }
    }

    public GroupByShardMerger openSpanMapMerge(ObjList<StreamGroupByMap> maps, int half) {
        spanMapMergeCount++;
        spanMapMerger.maps = maps;
        spanMapMerger.half = half;
        return spanMapMerger;
    }

    // The span maps must be sharded.
    public ObjList<Map> openShardMerge(ObjList<StreamGroupByMap> sources) {
        shardMergeCount++;
        mergeSources.clear();
        mergeSources.addAll(sources);
        if (destShards.size() == 0) {
            for (int i = 0; i < NUM_SHARDS; i++) {
                destShards.add(ownerMap.newMergeShard());
            }
        }
        for (int i = 0; i < NUM_SHARDS; i++) {
            final Map shard = destShards.getQuick(i);
            if (!shard.isOpen()) {
                shard.setMemoryTracker(memoryTracker);
                shard.reopen();
            }
        }
        return destShards;
    }

    @Override
    public void release(int slot) {
        locks.releaseSlot(slot);
    }

    public void releaseAllResults() {
        for (int i = 0, n = frameRecords.size(); i < n; i++) {
            releaseResults(i);
        }
    }

    public void releaseResults(int frameIndex) {
        final int slot = frameIndex % frameRecords.size();
        clearResumeRange(frameIndex);
        final RecordChain records = frameRecords.getQuick(slot);
        if (records != null) {
            records.close();
            records.setMemoryTracker(null);
        }
        final DirectLongList values = frameValues.getQuick(slot);
        if (values != null) {
            values.close();
            values.setMemoryTracker(null);
        }
    }

    public void releaseSpanMap(int lane, StreamGroupByMap map) {
        spanMaps.getQuick(lane).release(map);
    }

    // Takes the span maps of the bucket in lane order, which fixes the order of their merge.
    public void takeSpanMaps(long key, ObjList<StreamGroupByMap> maps, IntList lanes) {
        for (int i = 0, n = spanMaps.size(); i < n; i++) {
            final StreamGroupByMap map = spanMaps.getQuick(i).take(key);
            if (map != null) {
                maps.add(map);
                lanes.add(i);
            }
        }
    }

    public void toTop() {
        releaseOwnerPinnedFrame();
        ownerExpectedFrameIndex = -1;
        lastFrameDecodeBytes = 0;
        lastFrameDecodeRowCount = 0;
        lastFrameResultBytes = 0;
        lastFrameRowCount = 0;
        updateWorkerFrameByteBudget(Math.min(Math.min(initialDispatchLimit, frameRecords.size()), workerWindow));
        releaseAllResults();
        if (filterContext != null) {
            filterContext.toTop();
        }
        if (spanMaps != null) {
            for (int i = 0, n = spanMaps.size(); i < n; i++) {
                spanMaps.getQuick(i).releaseAll();
            }
        }
        GroupByUtils.toTop(groupByFunctions);
        GroupByUtils.toTop(keyFunctions);
        if (perWorkerFunctions != null) {
            for (int i = 0, n = perWorkerFunctions.size(); i < n; i++) {
                GroupByUtils.toTop(perWorkerFunctions.getQuick(i));
            }
        }
        if (perWorkerKeys != null) {
            for (int i = 0, n = perWorkerKeys.size(); i < n; i++) {
                GroupByUtils.toTop(perWorkerKeys.getQuick(i));
            }
        }
    }

    private Throwable closeMaps(Throwable th) {
        memoryTracker = null;
        mergeSources.clear();
        for (int i = 0, n = destShards.size(); i < n; i++) {
            th = Misc.freeBestEffort(th, destShards.getQuick(i));
        }
        th = Misc.freeBestEffort(th, ownerMap);
        th = Misc.freeBestEffort(th, collectorMap);
        th = Misc.freeBestEffort(th, ownerBatchRows);
        th = Misc.freeObjListAndKeepObjectsBestEffort(th, perWorkerBatchRows);
        if (perWorkerMaps != null) {
            for (int i = 0, n = perWorkerMaps.size(); i < n; i++) {
                th = Misc.freeBestEffort(th, perWorkerMaps.getQuick(i));
            }
        }
        if (spanMaps != null) {
            for (int i = 0, n = spanMaps.size(); i < n; i++) {
                th = spanMaps.getQuick(i).close(th);
            }
        }
        return th;
    }

    private static Throwable cursorClosedBestEffort(Throwable th, ObjList<? extends Function> functions) {
        if (functions != null) {
            for (int i = 0, n = functions.size(); i < n; i++) {
                if (PerWorkerFunctionList.isOwned(functions, i)) {
                    th = Function.cursorClosedBestEffort(th, functions.getQuick(i));
                }
            }
        }
        return th;
    }

    private long getMemoryLimit() {
        final MemoryTracker tracker = memoryTracker;
        return tracker != null ? tracker.getLimit() : 0;
    }

    private long getMinFrameBytes() {
        return collectorMap != null
                ? Math.max(1L, configuration.getSqlSmallMapPageSize())
                : MIN_UNKEYED_FRAME_BYTES;
    }

    private int getResumeOffset(int frameIndex) {
        return (frameIndex % frameRecords.size()) * RESUME_STRIDE;
    }

    // Merges the second half of a bucket's span maps, which the caller sorts largest first, into the first half, a pair per task.
    private int getSegmentOffset(int frameIndex) {
        return (frameIndex % frameRecords.size()) * SEGMENT_STRIDE;
    }

    private static long scaleBytes(long measuredBytes, long measuredRows, long nextRows, long cap) {
        if (nextRows > measuredRows && measuredRows > 0) {
            final double bytesPerRow = (double) measuredBytes / measuredRows;
            final double scaled = Math.ceil(bytesPerRow * nextRows);
            return scaled >= cap ? cap : Math.max(measuredBytes, (long) scaled);
        }
        return measuredBytes;
    }

    private class SpanMapMerger implements GroupByShardMerger {
        private int half;
        private ObjList<StreamGroupByMap> maps;

        @Override
        public AsyncQueryProgressState getProgressState() {
            return progressState;
        }

        @Override
        public int maybeAcquire(int carrierId, boolean owner, ExecutionCircuitBreaker circuitBreaker) {
            return AsyncStreamGroupByAtom.this.maybeAcquire(carrierId, owner, circuitBreaker);
        }

        @Override
        public void mergeShard(int slotId, int pairIndex) {
            maps.getQuick(pairIndex).merge(maps.getQuick(half + pairIndex), getUpdater(slotId));
        }

        @Override
        public void release(int slotId) {
            AsyncStreamGroupByAtom.this.release(slotId);
        }
    }

    // The reducing thread and the owner share the lists; a lane only adds to segments the owner has not taken.
    private static class SpanMaps {
        private final ObjList<StreamGroupByMap> freeMaps = new ObjList<>();
        private final ObjList<StreamGroupByMap> maps = new ObjList<>();
        private final LongList openKeys = new LongList();
        private final ObjList<StreamGroupByMap> openMaps = new ObjList<>();
        private final StreamGroupByMap prototype;

        private SpanMaps(StreamGroupByMap prototype) {
            this.prototype = prototype;
        }

        private StreamGroupByMap acquire(CairoConfiguration configuration, MemoryTracker memoryTracker, long key, GroupByFunctionsUpdater updater) {
            final StreamGroupByMap map;
            synchronized (this) {
                final int index = openKeys.indexOf(key);
                if (index > -1) {
                    return openMaps.getQuick(index);
                }
                if (freeMaps.size() > 0) {
                    map = freeMaps.getLast();
                    freeMaps.setPos(freeMaps.size() - 1);
                } else {
                    map = prototype.newInstance(configuration);
                    maps.add(map);
                }
                openKeys.add(key);
                openMaps.add(map);
            }
            if (!map.isOpen()) {
                map.reopen(memoryTracker, updater);
            }
            map.clear(key);
            return map;
        }

        private synchronized Throwable close(Throwable th) {
            for (int i = 0, n = maps.size(); i < n; i++) {
                th = Misc.freeBestEffort(th, maps.getQuick(i));
            }
            openKeys.clear();
            openMaps.clear();
            freeMaps.clear();
            freeMaps.addAll(maps);
            return th;
        }

        private synchronized int getKeyCapacity() {
            int capacity = 0;
            for (int i = 0, n = maps.size(); i < n; i++) {
                capacity = Math.max(capacity, maps.getQuick(i).getKeyCapacity());
            }
            return capacity;
        }

        private synchronized int getShardKeyCapacity() {
            int capacity = 0;
            for (int i = 0, n = maps.size(); i < n; i++) {
                capacity = Math.max(capacity, maps.getQuick(i).getShardKeyCapacity());
            }
            return capacity;
        }

        private synchronized void release(StreamGroupByMap map) {
            freeMaps.add(map);
        }

        private synchronized void releaseAll() {
            freeMaps.addAll(openMaps);
            openKeys.clear();
            openMaps.clear();
        }

        private synchronized StreamGroupByMap take(long key) {
            final int index = openKeys.indexOf(key);
            if (index < 0) {
                return null;
            }
            final StreamGroupByMap map = openMaps.getQuick(index);
            openKeys.removeIndex(index);
            openMaps.remove(index);
            return map;
        }
    }
}
