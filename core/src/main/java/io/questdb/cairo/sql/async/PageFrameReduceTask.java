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

package io.questdb.cairo.sql.async;

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ImplicitCastException;
import io.questdb.cairo.sql.PageFrameAddressCache;
import io.questdb.cairo.sql.PageFrameMemory;
import io.questdb.cairo.sql.PageFrameMemoryPool;
import io.questdb.cairo.sql.PageFrameMemoryRecord;
import io.questdb.cairo.sql.PartitionFormat;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.StatefulAtom;
import io.questdb.std.DirectLongList;
import io.questdb.std.FlyweightMessageContainer;
import io.questdb.std.IntHashSet;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.Mutable;
import io.questdb.std.NumericException;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Vect;
import io.questdb.std.str.StringSink;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;

public class PageFrameReduceTask implements QuietCloseable, Mutable {
    public static final byte TYPE_FILTER = 0;
    public static final byte TYPE_GROUP_BY = 4;
    public static final byte TYPE_HORIZON_JOIN = 3;
    public static final byte TYPE_TOP_K = 1;
    public static final byte TYPE_WINDOW_JOIN = 2;

    // Concatenated per-sub-frame filteredRows for a multi-sub-frame run (subFrameCount > 1); a single
    // sub-frame keeps using filteredRows directly with no copy. See runReduce.
    private final DirectLongList accumulatedRows;
    private final DirectLongList auxAddresses;
    private final DirectLongList dataAddresses;
    private final StringSink errorMsg = new StringSink();
    private final DirectLongList filteredRows; // Used for TYPE_FILTER, TYPE_WINDOW_JOIN and TYPE_HORIZON_JOIN.
    // TYPE_FILTER with a projection over it: the projected columns' values of the filtered rows,
    // see io.questdb.griffin.engine.table.FrameProjection; valid when isProjected
    private final DirectLongList projectedValues;
    // TYPE_FILTER whose consumer reads record blocks: the filtered rows' values of the frame's
    // fixed-size columns, gathered by the filtering thread, see AsyncFilterAtom#gather; valid when isGathered
    private final DirectLongList gatheredValues;
    private boolean isGathered;
    private boolean isProjected;
    private final PageFrameMemoryPool frameMemoryPool;
    private final long frameQueueCapacity;
    // Per-sub-frame logical matching-row count (what the reducer reports via setFilteredRowCount).
    private final LongList subFrameRowCounts = new LongList();
    // Per-sub-frame start offset into the run's rows list, with a trailing total (size subFrameCount + 1).
    private final LongList subFrameRowOffsets = new LongList();
    private int errno = CairoException.NON_CRITICAL;
    private byte errorKind = AsyncQueryErrorKind.KIND_NONE;
    private int errorMessagePosition;
    private long filteredRowCount;
    // Global frame index of this run's first sub-frame.
    private int firstFrameIndex;
    // Global index of the sub-frame currently visible to the reducer (firstFrameIndex + j). The reducer
    // sees one sub-frame at a time, so getFrameRowCount/isParquetFrame/populateFrameMemory stay unchanged.
    private int frameIndex = Integer.MAX_VALUE;
    private PageFrameMemory frameMemory;
    private PageFrameSequence<?> frameSequence;
    private long frameSequenceId = -1;
    private int interruptionReason = SqlExecutionCircuitBreaker.STATE_OK;
    // Valid for TYPE_FILTER and TYPE_HORIZON_JOIN only. When set, the reducer sets filteredRowCount
    // and the collecting cursor must not read filteredRows: a filtered TYPE_HORIZON_JOIN reducer
    // still fills it with the filtered row indexes.
    private boolean isCountOnly;
    private boolean isOutOfMemory;
    // Number of sub-frames in this run (>= 1). A native frame or an unsplit parquet row group is 1.
    private int subFrameCount;
    // The run index in the dispatch/collect protocol (one task == one row-group run).
    private int taskIndex = Integer.MAX_VALUE;
    private byte taskType;

    public PageFrameReduceTask(CairoConfiguration configuration, int memoryTag) {
        try {
            this.frameQueueCapacity = configuration.getPageFrameReduceQueueCapacity();
            this.filteredRows = new DirectLongList(configuration.getPageFrameReduceRowIdListCapacity(), memoryTag);
            // Only a run of several sub-frames fills it, so it allocates on first use.
            this.accumulatedRows = new DirectLongList(configuration.getPageFrameReduceRowIdListCapacity(), memoryTag, true);
            this.projectedValues = new DirectLongList(16, memoryTag);
            this.gatheredValues = new DirectLongList(16, memoryTag);
            this.dataAddresses = new DirectLongList(configuration.getPageFrameReduceColumnListCapacity(), memoryTag);
            this.auxAddresses = new DirectLongList(configuration.getPageFrameReduceColumnListCapacity(), memoryTag);
            this.frameMemoryPool = new PageFrameMemoryPool(configuration, 0L);
            // The task belongs to a queue that every query shares, and a later frame may be another
            // query's: the pool frees a covered frame once the task is collected, and a record over
            // it is not stable.
            frameMemoryPool.setKeepsCoveredFramesForQuery(false);
        } catch (Throwable th) {
            close();
            throw th;
        }
    }

    public static void populateJitAddresses(
            @NotNull PageFrameMemory frameMemory,
            @NotNull PageFrameAddressCache pageAddressCache,
            @NotNull DirectLongList dataAddresses,
            @NotNull DirectLongList auxAddresses
    ) {
        final int columnCount = pageAddressCache.getColumnCount();

        dataAddresses.clear();
        for (int columnIndex = 0; columnIndex < columnCount; columnIndex++) {
            dataAddresses.add(frameMemory.getPageAddress(columnIndex));
        }

        auxAddresses.clear();
        for (int columnIndex = 0; columnIndex < columnCount; columnIndex++) {
            auxAddresses.add(
                    pageAddressCache.isVarSizeColumn(columnIndex)
                            ? frameMemory.getAuxPageAddress(columnIndex)
                            : 0
            );
        }
    }

    // The message of a reducer error that carries none.
    static String getUnexpectedErrorMessage(byte taskType) {
        return taskType == TYPE_GROUP_BY ? "unexpected reduce error" : "unexpected filter error";
    }

    /**
     * Builds the typed exception to re-throw at the collector. The kind is the class
     * of the throwable captured by the worker via {@link #setErrorMsg(Throwable)};
     * {@link ImplicitCastException} and {@link NumericException} are preserved so
     * callers (and the fuzzer oracle) can recognise legitimate user-facing errors.
     * All other throwables fall back to a non-critical {@link CairoException}, which
     * preserves the pre-existing behaviour for truly unexpected errors (e.g. NPE).
     */
    public RuntimeException buildError() {
        return switch (errorKind) {
            case AsyncQueryErrorKind.KIND_IMPLICIT_CAST ->
                    ImplicitCastException.instance().position(errorMessagePosition).put(errorMsg);
            case AsyncQueryErrorKind.KIND_NUMERIC ->
                    NumericException.instance().position(errorMessagePosition).put(errorMsg);
            // critical(errno) preserves the worker's errno and, with it, isCritical();
            // errno == NON_CRITICAL reduces to the previous nonCritical() behaviour.
            default -> CairoException.critical(errno)
                    .position(errorMessagePosition)
                    .put(errorMsg)
                    .setInterruptionReason(interruptionReason)
                    .setOutOfMemory(isOutOfMemory);
        };
    }

    @Override
    public void clear() {
        filteredRowCount = 0;
        subFrameCount = 0;
        isCountOnly = false;
        filteredRows.resetCapacity();
        accumulatedRows.close();
        subFrameRowCounts.clear();
        subFrameRowOffsets.clear();
        projectedValues.resetCapacity();
        isProjected = false;
        gatheredValues.resetCapacity();
        isGathered = false;
        dataAddresses.resetCapacity();
        auxAddresses.resetCapacity();
        frameMemoryPool.clear();
    }

    @Override
    public void close() {
        filteredRowCount = 0;
        subFrameCount = 0;
        isCountOnly = false;
        Misc.free(filteredRows);
        Misc.free(accumulatedRows);
        Misc.free(projectedValues);
        isProjected = false;
        Misc.free(gatheredValues);
        isGathered = false;
        Misc.free(dataAddresses);
        Misc.free(auxAddresses);
        Misc.free(frameMemoryPool);
    }

    /**
     * Returns list of pointers to aux vectors (var-size columns only).
     */
    public DirectLongList getAuxAddresses() {
        return auxAddresses;
    }

    /**
     * Returns list of pointers to data vectors.
     */
    public DirectLongList getDataAddresses() {
        return dataAddresses;
    }

    public long getFilteredRowCount() {
        return filteredRowCount;
    }

    public DirectLongList getFilteredRows() {
        return filteredRows;
    }

    /**
     * The projected columns' values of the filtered rows, see {@link #isProjected()}.
     */
    public DirectLongList getProjectedValues() {
        return projectedValues;
    }

    /**
     * The filtered rows' gathered column values, see {@link #isGathered()}.
     */
    public DirectLongList getGatheredValues() {
        return gatheredValues;
    }

    /**
     * Whether the filtering thread gathered the frame's fixed-size columns for its filtered rows.
     */
    public boolean isGathered() {
        return isGathered;
    }

    public void setGathered(boolean gathered) {
        isGathered = gathered;
    }

    /**
     * Whether the filtering thread computed the projection's columns for this frame's rows.
     */
    public boolean isProjected() {
        return isProjected;
    }

    public void setProjected(boolean projected) {
        isProjected = projected;
    }

    public int getFrameIndex() {
        return frameIndex;
    }

    public PageFrameMemory getFrameMemory() {
        return frameMemory;
    }

    /**
     * The task's own pool, which the reducers of its frames decode into; tests read what it holds
     * between queries.
     */
    @TestOnly
    public PageFrameMemoryPool getFrameMemoryPool() {
        return frameMemoryPool;
    }

    public long getFrameRowCount() {
        return frameSequence.getFrameRowCount(frameIndex);
    }

    public PageFrameSequence<?> getFrameSequence() {
        return frameSequence;
    }

    @SuppressWarnings({"unchecked", "unused"})
    public <T extends StatefulAtom> PageFrameSequence<T> getFrameSequence(Class<T> unused) {
        return (PageFrameSequence<T>) frameSequence;
    }

    public long getFrameSequenceId() {
        return frameSequenceId;
    }

    /**
     * Returns the per-query memory tracker captured by the owning frame sequence
     * at workload start, or {@code null} between workloads / when no per-query
     * limit is configured. Workers feed this to tracker-aware allocation paths.
     */
    public MemoryTracker getMemoryTracker() {
        return frameSequence != null ? frameSequence.getMemoryTracker() : null;
    }

    // Number of sub-frames in this run; the collector iterates them one at a time via the sequence so the
    // row-group run stays one unit of parallel work while every cursor still sees one frame per collect.
    public int getSubFrameCount() {
        return subFrameCount;
    }

    public int getTaskIndex() {
        return taskIndex;
    }

    public byte getTaskType() {
        return taskType;
    }

    public boolean hasError() {
        return !errorMsg.isEmpty();
    }

    public boolean isCancelled() {
        return interruptionReason == SqlExecutionCircuitBreaker.STATE_CANCELLED;
    }

    public boolean isCountOnly() {
        return isCountOnly;
    }

    public boolean isOutOfMemory() {
        return isOutOfMemory;
    }

    public boolean isParquetFrame() {
        return frameSequence.getPageFrameAddressCache().getFrameFormat(frameIndex) == PartitionFormat.PARQUET;
    }

    public boolean isSingleKeyCoveredFrame() {
        return frameSequence.getPageFrameAddressCache().isFrameSingleKeyCovered(frameIndex);
    }

    public void of(PageFrameSequence<?> frameSequence, int taskIndex, boolean countOnly) {
        this.frameSequence = frameSequence;
        final boolean sameQueryExecution = frameSequenceId == frameSequence.getId();
        this.frameSequenceId = frameSequence.getId();
        this.taskType = frameSequence.getTaskType();
        this.taskIndex = taskIndex;
        this.firstFrameIndex = frameSequence.getTaskFirstFrame(taskIndex);
        this.subFrameCount = frameSequence.getTaskFrameCount(taskIndex);
        this.frameIndex = firstFrameIndex;
        this.isCountOnly = countOnly;
        // Rebind the per-query tracker on every task: clear() nulls it on the
        // pool between tasks, and the pool.of() below only re-runs on a fresh
        // query. Top K uses its own frame memory pool, so this is a no-op there.
        frameMemoryPool.setMemoryTracker(frameSequence.getMemoryTracker());
        // Initialize the memory pool if the task wasn't previously initialized for the same query,
        // or it belongs to top K. Top K uses its own frame memory pool.
        if (!sameQueryExecution && taskType != TYPE_TOP_K) {
            frameMemoryPool.of(frameSequence.getPageFrameAddressCache());
        }
        frameMemory = null;
        // A result slot frees its lists between queries, see releaseMemory().
        filteredRows.reopen();
        projectedValues.reopen();
        gatheredValues.reopen();
        dataAddresses.reopen();
        auxAddresses.reopen();
        filteredRows.clear();
        isProjected = false;
        isGathered = false;
        accumulatedRows.clear();
        subFrameRowCounts.clear();
        subFrameRowOffsets.clear();
        filteredRowCount = 0;
        errorMsg.clear();
        errorMessagePosition = 0;
        errno = CairoException.NON_CRITICAL;
        errorKind = AsyncQueryErrorKind.KIND_NONE;
        interruptionReason = SqlExecutionCircuitBreaker.STATE_OK;
        isOutOfMemory = false;
    }

    public PageFrameMemory populateFrameMemory() {
        assert taskType != TYPE_TOP_K;
        frameMemory = frameMemoryPool.navigateTo(frameIndex);
        return frameMemory;
    }

    public PageFrameMemory populateFrameMemory(IntHashSet columnIndexes) {
        assert taskType != TYPE_TOP_K;
        frameMemory = frameMemoryPool.navigateTo(frameIndex, columnIndexes);
        return frameMemory;
    }

    // Must be called after populateFrameMemory.
    public void populateJitData() {
        populateJitData(frameMemory);
    }

    // Useful when using external frame memory pool.
    public void populateJitData(@NotNull PageFrameMemory frameMemory) {
        assert frameMemory.getFrameIndex() == frameIndex;
        populateJitAddresses(frameMemory, frameSequence.getPageFrameAddressCache(), dataAddresses, auxAddresses);
        if (!isCountOnly) {
            final long rowCount = getFrameRowCount();
            if (filteredRows.getCapacity() < rowCount) {
                filteredRows.setCapacity(rowCount);
            }
        }
    }

    public boolean populateRemainingColumns(IntHashSet filterColumnIndexes, DirectLongList filteredRows, boolean fillWithNulls) {
        assert frameMemory != null;
        return frameMemory.populateRemainingColumns(filterColumnIndexes, filteredRows, fillWithNulls);
    }

    /**
     * Positions the task to present the j-th sub-frame of the run as a standalone frame, so the unchanged
     * collector reads it through getFilteredRows / getFilteredRowCount / getFrameIndex / getFrameMemory.
     * A single sub-frame (the common, unsplit case) is already in place from reduce, and the task keeps
     * the frame memory its reduce bound: navigating again would ask the pool for the whole frame, which
     * the pool never serves from a late-materialized decode (a column subset whose other columns hold
     * the filtered rows only, compacted or not), so the row group would decode a second time. Only a
     * reduce that bound no frame memory navigates here. A split run copies the sub-frame's rows to the
     * front of filteredRows and navigates to the sub-frame again, which re-decodes it (the budget-0 pool
     * kept only the last sub-frame decoded). Reading only matching rows is correct against a full
     * re-decode and a late-materialised buffer alike.
     */
    public void positionAtSubFrame(int subFrame) {
        frameIndex = firstFrameIndex + subFrame;
        // A cancelled task (runReduce skipped on a tripped circuit breaker) or a run that threw mid-way
        // (a reducer error on sub-frame > 0) has no complete output for this sub-frame: its per-sub-frame
        // arrays are short. runReduce keeps subFrameRowOffsets one entry ahead of subFrameRowCounts even on
        // a throw, so both checks below hold together; present an empty frame so the collector's
        // `filteredRows.size() == filteredRowCount` invariant holds before it discards the frame on
        // hasError()/isActive()==false, and never index subFrameRowOffsets past its end. This mirrors the
        // pre-run-task state of a cancelled task (filteredRows cleared, count 0) and avoids a re-decode.
        if (subFrame >= subFrameRowCounts.size() || subFrame + 1 >= subFrameRowOffsets.size()) {
            filteredRowCount = 0;
            filteredRows.clear();
            return;
        }
        filteredRowCount = subFrameRowCounts.getQuick(subFrame);
        if (subFrameCount > 1) {
            final long offset = subFrameRowOffsets.getQuick(subFrame);
            final long len = subFrameRowOffsets.getQuick(subFrame + 1) - offset;
            filteredRows.clear();
            if (len > 0) {
                // Grow-only: the sub-frames of a split run have varying match counts, so an unconditional
                // setCapacity would shrink-then-grow (realloc) on every collect. Match populateJitData.
                if (filteredRows.getCapacity() < len) {
                    filteredRows.setCapacity(len);
                }
                Vect.memcpy(filteredRows.getAddress(), accumulatedRows.getAddress() + (offset << 3), len << 3);
                filteredRows.setPos(len);
            }
        }
        if (subFrameCount > 1 || frameMemory == null || frameMemory.getFrameIndex() != frameIndex) {
            frameMemory = frameMemoryPool.navigateTo(frameIndex);
        }
    }

    public void releaseFrameMemory() {
        frameMemoryPool.releaseDecodedFrameBuffers();
        frameMemoryPool.releasePartitionFrameWindow();
        frameMemory = null;
    }

    /**
     * Reduces the whole row-group run as a single unit of parallel work. The split into bounded
     * sub-frames is the producer's; this drives the per-frame reducer over the run's sub-frames in
     * order on one worker, presenting one sub-frame at a time (so the reducer kernels are unchanged) and
     * snapshotting each sub-frame's output. A single sub-frame (the common, unsplit case) runs the
     * reducer exactly once with no extra copy.
     */
    public void runReduce(
            int workerId,
            @NotNull PageFrameMemoryRecord record,
            @NotNull SqlExecutionCircuitBreaker circuitBreaker,
            @Nullable PageFrameSequence<?> stealingFrameSequence
    ) {
        final PageFrameReducer reducer = frameSequence.getReducer();
        accumulatedRows.clear();
        subFrameRowCounts.clear();
        subFrameRowOffsets.clear();
        long accumulatedLen = 0;
        for (int j = 0; j < subFrameCount; j++) {
            subFrameRowOffsets.add(accumulatedLen);
            frameIndex = firstFrameIndex + j;
            frameMemory = null;
            filteredRows.clear();
            filteredRowCount = 0;
            reducer.reduce(workerId, record, this, circuitBreaker, stealingFrameSequence);
            subFrameRowCounts.add(filteredRowCount);
            // The budget-0 pool overwrites this sub-frame's decode on the next navigateTo, so a split run
            // must retain each sub-frame's matching rows here; a single sub-frame keeps filteredRows as is.
            if (subFrameCount > 1) {
                accumulatedRows.addAll(filteredRows);
            }
            accumulatedLen += filteredRows.size();
        }
        subFrameRowOffsets.add(accumulatedLen);
    }

    public void setErrorMsg(Throwable th) {
        if (th instanceof FlyweightMessageContainer fmc) {
            errorMsg.put(fmc.getFlyweightMessage());
            errorMessagePosition = fmc.getPosition();
        } else {
            final String msg = th.getMessage();
            errorMsg.put(msg != null ? msg : getUnexpectedErrorMessage(taskType));
        }

        if (th instanceof CairoException ce) {
            errno = ce.getErrno();
            interruptionReason = ce.getInterruptionReason();
            isOutOfMemory = ce.isOutOfMemory();
        }

        errorKind = AsyncQueryErrorKind.of(th);
    }

    public void setFilteredRowCount(long filteredRowCount) {
        this.filteredRowCount = filteredRowCount;
    }

    public void setTaskType(byte taskType) {
        this.taskType = taskType;
    }

    void collected() {
        collected(false);
    }

    void collected(boolean forceCollect) {
        final long taskCount = frameSequence.getTaskCount();

        // tasks are published in ascending order, so when we see the last task index
        // we free up the remaining resources
        if (taskIndex + 1 == taskCount) {
            frameSequence.markAsDone();
        }

        frameSequence = null;
        frameMemory = null;

        // We have to reset capacity only on max all queue items
        // What we are avoiding here is resetting capacity on 1000 tasks given our queue size
        // is 32 items. If our particular producer resizes queue items to 10x of the initial size
        // we let these sizes stick until produce starts to wind down.
        if (forceCollect || taskIndex >= taskCount - frameQueueCapacity) {
            clear();
        } else {
            // Never keep decoded frames around, Parquet or covered, to avoid OOM even if there is an
            // ongoing query: the slot belongs to the shared queue, and keeps nothing of its frame
            // once collected.
            releaseFrameMemory();
        }
    }

    // A completion-tracked task reduces into its sequence's result slot, so the queued task holds nothing to release.
    // It drops its references before its queue slot goes back to the publishers.
    void detach() {
        frameSequence = null;
        frameMemory = null;
    }

    long getTaskRowCount() {
        // Scheduling budgets cover the whole run; reducers still read one subframe at a time.
        long rowCount = 0;
        for (int i = 0; i < subFrameCount; i++) {
            rowCount += frameSequence.getFrameRowCount(firstFrameIndex + i);
        }
        return rowCount;
    }

    // Frees the native memory and keeps the task for reuse: of() reopens the lists. A completion-tracked sequence keeps
    // its result slots while its factory sits in the cache, so they hold no memory meanwhile. Returns the cleanup
    // failure chain, as the Misc best-effort methods do.
    Throwable releaseMemory(Throwable cleanupFailure) {
        filteredRows.close();
        accumulatedRows.close();
        projectedValues.close();
        isProjected = false;
        gatheredValues.close();
        isGathered = false;
        dataAddresses.close();
        auxAddresses.close();
        return Misc.clearBestEffort(cleanupFailure, frameMemoryPool);
    }
}
