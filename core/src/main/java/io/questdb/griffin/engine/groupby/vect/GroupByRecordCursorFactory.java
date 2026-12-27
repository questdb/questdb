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

package io.questdb.griffin.engine.groupby.vect;

import io.questdb.MessageBus;
import io.questdb.cairo.AbstractRecordCursorFactory;
import io.questdb.cairo.ArrayColumnTypes;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoEngine;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.ColumnTypes;
import io.questdb.cairo.sql.AtomicBooleanCircuitBreaker;
import io.questdb.cairo.sql.PageFrame;
import io.questdb.cairo.sql.PageFrameAddressCache;
import io.questdb.cairo.sql.PageFrameCursor;
import io.questdb.cairo.sql.PageFrameMemoryPool;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.async.AsyncQueryErrorState;
import io.questdb.cairo.sql.async.AsyncQueryProgressState;
import io.questdb.cairo.sql.async.QueryParallelFiberDispatcher;
import io.questdb.cairo.sql.async.QueryParallelOwnerLoop;
import io.questdb.cairo.sql.async.WorkStealingStrategy;
import io.questdb.cairo.sql.async.WorkStealingStrategyFactory;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.PerWorkerLocks;
import io.questdb.griffin.engine.SharedCursorHandover;
import io.questdb.log.Log;
import io.questdb.log.LogFactory;
import io.questdb.mp.MCSequence;
import io.questdb.mp.MPSequence;
import io.questdb.mp.RingQueue;
import io.questdb.mp.SOUnboundedCountDownLatch;
import io.questdb.mp.Worker;
import io.questdb.std.DirectLongLongSortedList;
import io.questdb.std.IntList;
import io.questdb.std.Long256;
import io.questdb.std.Long256Impl;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import io.questdb.std.ObjectPool;
import io.questdb.std.Rosti;
import io.questdb.std.RostiAllocFacade;
import io.questdb.std.Transient;
import io.questdb.std.Unsafe;
import io.questdb.std.str.CharSink;
import io.questdb.tasks.VectorAggregateTask;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;

import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import static io.questdb.cairo.sql.PartitionFrameCursorFactory.ORDER_ASC;

public class GroupByRecordCursorFactory extends AbstractRecordCursorFactory {
    // Capacity that hash tables shrink to after execution and that idle worker-copy plans start with.
    // 16 is the minimum size usable on arm.
    public static final int ROSTI_MINIMIZED_SIZE = 16;
    private final static Log LOG = LogFactory.getLog(GroupByRecordCursorFactory.class);

    private final AsyncQueryErrorState aggregateError = new AsyncQueryErrorState();
    private final RostiRecordCursor cursor;
    private final SOUnboundedCountDownLatch doneLatch = new SOUnboundedCountDownLatch();
    private final ObjectPool<VectorAggregateEntry> entryPool;
    private final PageFrameAddressCache frameAddressCache;
    private final int keyColumnIndex;
    private final int keyColumnIndexInThisCursor;
    // Number of (frame, function) aggregations over frames whose key column holds no data; see
    // VectorAggregateFunction.initNullKeyRosti().
    private final AtomicLong nullKeyFrameCounter = new AtomicLong();
    private final AtomicInteger oomCounter = new AtomicInteger();
    private final QueryParallelOwnerLoop ownerLoop = new QueryParallelOwnerLoop();
    private final PerWorkerLocks perWorkerLocks; // used to protect pRosti and VAF's internal slots
    private final AsyncQueryProgressState progressState = new AsyncQueryProgressState();
    private final RostiAllocFacade raf;
    private final int rostiCapacity;
    private final ArrayColumnTypes rostiColumnTypes = new ArrayColumnTypes();
    private final AtomicBooleanCircuitBreaker sharedCircuitBreaker; // used to signal cancellation to workers
    private final AtomicInteger startedCounter = new AtomicInteger();
    private final WorkStealingStrategy workStealingStrategy;
    private final int workerCount;
    private RecordCursorFactory base;
    private ObjList<PageFrameMemoryPool> frameMemoryPools; // per worker pools
    private boolean isRostiAllocated;
    // A single-key map with the same value columns as the per-worker maps. It carries the NULL key
    // values of frames whose key column holds no data into the result map; see
    // RostiRecordCursor.initNullKeyRosti().
    private long pNullKeyRosti;
    private long[] pRosti;
    private ObjList<RostiSharedCursor> sharedCursors;
    private ObjList<VectorAggregateFunction> vafList;

    public GroupByRecordCursorFactory(
            CairoEngine engine,
            CairoConfiguration configuration,
            RecordCursorFactory base,
            RecordMetadata metadata,
            @Transient ColumnTypes columnTypes,
            int workerCount,
            @Transient ObjList<VectorAggregateFunction> vafList,
            int keyColumnIndexInBase,
            int keyColumnIndexInThisCursor,
            @Transient @Nullable IntList symbolTableSkewIndex
    ) {
        this(
                engine,
                configuration,
                base,
                metadata,
                columnTypes,
                configuration.getGroupByMapCapacity(),
                workerCount,
                vafList,
                keyColumnIndexInBase,
                keyColumnIndexInThisCursor,
                symbolTableSkewIndex
        );
    }

    /**
     * @param rostiCapacity capacity each worker's hash table starts with when the first cursor
     *                      opens: the configured one
     *                      ({@link CairoConfiguration#getGroupByMapCapacity()}) for a plan that
     *                      runs, {@link #ROSTI_MINIMIZED_SIZE} for one that never does, such as the
     *                      plan of a sub-query in a per-worker copy of a function, which takes the
     *                      sub-query's result over from the function it copies
     */
    public GroupByRecordCursorFactory(
            CairoEngine engine,
            CairoConfiguration configuration,
            RecordCursorFactory base,
            RecordMetadata metadata,
            @Transient ColumnTypes columnTypes,
            int rostiCapacity,
            int workerCount,
            @Transient ObjList<VectorAggregateFunction> vafList,
            int keyColumnIndexInBase,
            int keyColumnIndexInThisCursor,
            @Transient @Nullable IntList symbolTableSkewIndex
    ) {
        super(metadata);
        this.base = base;
        // Keep the functions reachable by _close() while copying the caller's transient list.
        this.vafList = vafList;
        try {
            this.workerCount = workerCount;
            entryPool = new ObjectPool<>(VectorAggregateEntry::new, configuration.getGroupByPoolCapacity());
            // columnTypes and functions must align in the following way:
            // columnTypes[0] is the type of key, for now single key is supported
            // functions.size = columnTypes.size - 1, functions do not have instance for key, only for values
            // functions[0].type == columnTypes[1]
            // ...
            // functions[n].type == columnTypes[n+1]

            this.frameAddressCache = new PageFrameAddressCache();
            perWorkerLocks = new PerWorkerLocks(configuration, workerCount);
            sharedCircuitBreaker = new AtomicBooleanCircuitBreaker(engine);
            workStealingStrategy = WorkStealingStrategyFactory.getInstance(configuration, workerCount);
            workStealingStrategy.of(startedCounter);
            // first column is INT or SYMBOL
            pRosti = new long[workerCount];
            this.vafList = new ObjList<>(vafList);
            raf = configuration.getRostiAllocFacade();
            this.rostiCapacity = rostiCapacity;
            final int columnCount = columnTypes.getColumnCount();
            for (int i = 0; i < columnCount; i++) {
                rostiColumnTypes.add(columnTypes.getColumnType(i));
            }
            this.keyColumnIndexInThisCursor = keyColumnIndexInThisCursor;
            keyColumnIndex = keyColumnIndexInBase;
            final IntList columnSkewIndex = new IntList(columnCount);
            if (symbolTableSkewIndex != null && symbolTableSkewIndex.size() > 0) {
                final IntList symbolSkew = new IntList(symbolTableSkewIndex.size());
                symbolSkew.addAll(symbolTableSkewIndex);
                cursor = new RostiRecordCursor(columnCount, columnSkewIndex, symbolSkew);
            } else {
                cursor = new RostiRecordCursor(columnCount, columnSkewIndex, null);
            }

            this.frameMemoryPools = new ObjList<>(workerCount);
            for (int i = 0; i < workerCount; i++) {
                // Single sequential scan; no LRU caching needed across frames.
                frameMemoryPools.add(new PageFrameMemoryPool(configuration, 0L));
            }
        } catch (Throwable th) {
            Misc.free(this, th);
            throw th;
        }
    }

    @Override
    public RecordCursorFactory getBaseFactory() {
        return base;
    }

    // Vector aggregates are column-bound builtins (sum/min/max/avg/count/...) with no argument
    // expressions, hence deterministic by construction; stability is the base's.
    @Override
    public boolean isNonDeterministic() {
        return base.isNonDeterministic();
    }

    @Override
    public boolean isStableAcrossRewinds() {
        return base.isStableAcrossRewinds();
    }

    @Override
    public boolean isLegacyStableWithinExecution() {
        return base.isLegacyStableWithinExecution();
    }

    @Override
    public RecordCursor getCursor(SqlExecutionContext executionContext) throws SqlException {
        if (cursor.handover.acquirePrimary()) {
            if (cursor.isRostiBuilt) {
                cursor.toTop();
            }
            return cursor;
        }
        try {
            return openCursor(executionContext);
        } catch (Throwable th) {
            cursor.handover.abortPrimary();
            throw th;
        }
    }

    /**
     * Returns how many times the last execution aggregated a page frame whose key column holds no
     * data, counting once per frame and function. Such frames go through the function's SIMD kernel
     * rather than the keyed natives.
     */
    @TestOnly
    public long getNullKeyFrameCount() {
        return nullKeyFrameCounter.get();
    }

    /**
     * The native memory of the NULL key's map, which the factory allocates with the per-worker maps and frees on close;
     * 0 before the first cursor opens.
     */
    @TestOnly
    public long getNullKeyMapMemory() {
        return pNullKeyRosti != 0 ? Rosti.getAllocMemory(pNullKeyRosti) : 0;
    }

    @Override
    public RecordCursor getSharedCursor(SqlExecutionContext executionContext, int sharedId) throws SqlException {
        assert sharedId > 0;
        if (sharedCursors == null) {
            sharedCursors = new ObjList<>();
        }
        final int idx = sharedId - 1;
        RostiSharedCursor shared = sharedCursors.getQuiet(idx);
        if (shared == null) {
            shared = new RostiSharedCursor();
            sharedCursors.extendAndSet(idx, shared);
        }
        assert !shared.isOpen;
        // A shared consumer on the build side of a hash join opens before the primary cursor and reads its
        // symbol tables as it opens; getCursor then shares the open primary until all consumers close.
        final boolean alreadyOpen = cursor.handover.acquireShared();
        if (!alreadyOpen) {
            try {
                openCursor(executionContext);
            } catch (Throwable th) {
                if (cursor.handover.releaseShared()) {
                    cursor.closeUnderlyingBestEffort(th);
                }
                throw th;
            }
        }
        shared.of();
        return shared;
    }

    @Override
    public boolean recordCursorSupportsLongTopK(int columnIndex) {
        final int columnType = getMetadata().getColumnType(columnIndex);
        return columnType == ColumnType.LONG || ColumnType.isTimestamp(columnType);
    }

    @Override
    public boolean recordCursorSupportsRandomAccess() {
        return true;
    }

    @Override
    public boolean supportsSharedCursors() {
        return true;
    }

    @Override
    public void toPlan(PlanSink sink) {
        sink.type("GroupBy");
        sink.meta("vectorized").val(true);
        sink.meta("workers").val(workerCount);
        sink.attr("keys").val("[").putBaseColumnName(keyColumnIndex).val("]");
        sink.optAttr("values", vafList, true);
        sink.child(base);
    }

    @Override
    public boolean usesCompiledFilter() {
        return base.usesCompiledFilter();
    }

    @Override
    public boolean usesIndex() {
        return base.usesIndex();
    }

    private static void addOffsets(
            IntList columnSkewIndex,
            @Transient ObjList<VectorAggregateFunction> vafList,
            int start,
            int end,
            long columnOffsets
    ) {
        for (int i = start; i < end; i++) {
            columnSkewIndex.add(Unsafe.getInt(columnOffsets + vafList.getQuick(i).getValueOffset() * 4L));
        }
    }

    private static int runWhatsLeft(
            MCSequence subSeq,
            RingQueue<VectorAggregateTask> queue,
            @Nullable QueryParallelFiberDispatcher dispatcher,
            QueryParallelOwnerLoop ownerLoop,
            AsyncQueryErrorState aggregateError,
            int queuedCount,
            int reclaimed,
            int mergedCount,
            int workerId,
            SOUnboundedCountDownLatch doneLatch,
            SqlExecutionCircuitBreaker circuitBreaker,
            AtomicBooleanCircuitBreaker sharedCB,
            WorkStealingStrategy workStealingStrategy
    ) {
        while (true) {
            ownerLoop.observeProgress();
            if (doneLatch.done(queuedCount)) {
                break;
            }
            final boolean isOwnerTripped = circuitBreaker.checkIfTrippedOrYield();
            if (isOwnerTripped) {
                sharedCB.cancel();
            }

            if (!ownerLoop.isOwnerParkable() && workStealingStrategy.shouldSteal(mergedCount)) {
                long cursor = subSeq.next();
                if (cursor > -1) {
                    VectorAggregateTask task = queue.get(cursor);
                    // run() releases the slot
                    // Keep draining even if an entry throws (e.g. OOM in a parquet decode): a
                    // survivor left in the shared queue references frame memory pools buildRosti
                    // frees on exit, so a later query would steal it and hit the freed pool.
                    // Surface the first error only once the queue is fully drained.
                    try {
                        if (dispatcher != null) {
                            task.entry.run(workerId, subSeq, cursor, dispatcher);
                        } else {
                            task.entry.run(workerId, subSeq, cursor);
                        }
                    } catch (Throwable th) {
                        aggregateError.setError(th);
                        sharedCB.cancel();
                    }
                    reclaimed++;
                } else {
                    ownerLoop.pause();
                }
            } else if (!ownerLoop.awaitProgressWhileDraining(isOwnerTripped)) {
                ownerLoop.pause();
            }
            mergedCount = -doneLatch.getCount();
        }
        return reclaimed;
    }

    private void allocateRosti() {
        final int keyType = ColumnType.tagOf(rostiColumnTypes.getColumnType(0));
        final int vafCount = vafList.size();
        try {
            // Allocate directly rather than through raf: this is not a per-worker map, and it holds a
            // single key, so it never grows. It goes before the per-worker maps: the RSS limit counts
            // a map's slots without checking them, so after the much larger per-worker maps the
            // limit would fail this map's small checked allocation.
            pNullKeyRosti = Rosti.alloc(rostiColumnTypes, ROSTI_MINIMIZED_SIZE);
            if (pNullKeyRosti == 0) {
                throw CairoException.nonCritical()
                        .put("could not allocate rosti hash table")
                        .setOutOfMemory(true);
            }
            for (int i = 0; i < workerCount; i++) {
                final long ptr = raf.alloc(rostiColumnTypes, rostiCapacity);
                if (ptr == 0) {
                    throw CairoException.nonCritical()
                            .put("could not allocate rosti hash table")
                            .setOutOfMemory(true);
                }
                pRosti[i] = ptr;
                switch (keyType) {
                    case ColumnType.INT -> Unsafe.putInt(Rosti.getInitialValueSlot(ptr, 0), Numbers.INT_NULL);
                    case ColumnType.SYMBOL ->
                            Unsafe.putInt(Rosti.getInitialValueSlot(ptr, 0), SymbolTable.VALUE_IS_NULL);
                    default -> {
                    }
                }
                // configure map with default values
                // when our execution order is sum(x) then min(y) over the same map
                // min(y) may not find any new keys slots(they will be created by first pass with sum(x))
                // for aggregation function to continue, such slots have to be initialized to the
                // appropriate value for the function.
                for (int j = 0; j < vafCount; j++) {
                    vafList.getQuick(j).initRosti(ptr);
                }
            }
        } catch (Throwable th) {
            for (int i = 0; i < workerCount; i++) {
                final long ptr = pRosti[i];
                if (ptr != 0) {
                    pRosti[i] = 0;
                    raf.free(ptr);
                }
            }
            freeNullKeyRosti();
            throw th;
        }

        // Copy the NULL key value from the per-worker maps' initial values, where their wrap-ups
        // also read it.
        Unsafe.putInt(Rosti.getInitialValueSlot(pNullKeyRosti, 0), Unsafe.getInt(Rosti.getInitialValueSlot(pRosti[0], 0)));

        // all maps are the same at this point
        // check where our keys are and pull them to front
        // skew logic assumes single key, for multiple keys skew would be different
        final long columnOffsets = Rosti.getValueOffsets(pRosti[0]);
        final IntList columnSkewIndex = cursor.columnSkewIndex;
        // key is in the middle, shift aggregates before the key one position left
        addOffsets(columnSkewIndex, vafList, 0, keyColumnIndexInThisCursor, columnOffsets);
        // this is offset of the key column
        columnSkewIndex.add(0);
        // add remaining aggregate columns as is
        addOffsets(columnSkewIndex, vafList, keyColumnIndexInThisCursor, vafCount, columnOffsets);
        cursor.pRostiBig = pRosti[0];
        isRostiAllocated = true;
    }

    private void freeNullKeyRosti() {
        final long pNullKeyRosti = this.pNullKeyRosti;
        this.pNullKeyRosti = 0;
        if (pNullKeyRosti != 0) {
            // Frees native memory and records it, which cannot fail.
            Rosti.free(pNullKeyRosti);
        }
    }

    private RecordCursor openCursor(SqlExecutionContext executionContext) throws SqlException {
        aggregateError.clear();
        oomCounter.set(0);
        nullKeyFrameCounter.set(0);
        if (!isRostiAllocated) {
            allocateRosti();
        }
        try {
            for (int i = 0, n = pRosti.length; i < n; i++) {
                raf.clear(pRosti[i]);
            }
            // clear state of aggregate functions
            for (int i = 0, n = vafList.size(); i < n; i++) {
                vafList.getQuick(i).clear();
            }
            final PageFrameCursor pageFrameCursor = base.getPageFrameCursor(executionContext, ORDER_ASC);
            return cursor.of(
                    base.getMetadata(),
                    pageFrameCursor,
                    executionContext.getMessageBus(),
                    executionContext.getCircuitBreaker(),
                    executionContext.getMemoryTracker()
            );
        } catch (Throwable th) {
            if (cursor.isOpen) {
                cursor.closeUnderlyingBestEffort(th);
            } else {
                shrinkRostiBestEffort(th);
            }
            throw th;
        }
    }

    private void resetRostiMemorySize() {
        for (int i = 0, n = pRosti.length; i < n; i++) {
            if (!raf.reset(pRosti[i], ROSTI_MINIMIZED_SIZE)) {
                LOG.debug().$("could not minimize rosti memory [i=").$(i).$(", currentSize=").$(Rosti.getSize(pRosti[i])).I$();
            }
        }
    }

    private @Nullable Throwable shrinkRostiBestEffort(@Nullable Throwable failure) {
        final long[] pRosti = this.pRosti;
        if (pRosti != null) {
            for (int i = 0, n = pRosti.length; i < n; i++) {
                try {
                    raf.reset(pRosti[i], ROSTI_MINIMIZED_SIZE);
                } catch (Throwable th) {
                    failure = Misc.foldCleanupFailure(failure, th);
                }
            }
        }
        return failure;
    }

    @Override
    protected void _close() {
        final RecordCursorFactory base = this.base;
        this.base = null;
        final ObjList<PageFrameMemoryPool> frameMemoryPools = this.frameMemoryPools;
        this.frameMemoryPools = null;
        final long[] pRosti = this.pRosti;
        this.pRosti = null;
        final ObjList<RostiSharedCursor> sharedCursors = this.sharedCursors;
        this.sharedCursors = null;
        final ObjList<VectorAggregateFunction> vafList = this.vafList;
        this.vafList = null;

        // Close any leaked open shared cursors and force-close the primary cursor BEFORE freeing
        // pRosti/frameMemoryPools/vafList/base so frameAddressCache, frameCursor, and raf.reset(pRostiBig, ...)
        // run while pRosti is still allocated.
        Throwable failure = Misc.freeObjListBestEffort(null, sharedCursors);
        if (cursor != null) {
            failure = cursor.forceCloseBestEffort(failure);
        }
        failure = Misc.freeObjListAndKeepObjectsBestEffort(failure, frameMemoryPools);
        failure = Misc.freeObjListBestEffort(failure, vafList);
        if (pRosti != null) {
            for (int i = 0, n = pRosti.length; i < n; i++) {
                final long pointer = pRosti[i];
                pRosti[i] = 0;
                if (pointer != 0) {
                    try {
                        raf.free(pointer);
                    } catch (Throwable th) {
                        failure = Misc.foldCleanupFailure(failure, th);
                    }
                }
            }
        }
        freeNullKeyRosti();
        failure = Misc.freeBestEffort(failure, base);
        CairoException.rethrowCleanupFailure(failure);
    }

    private class RostiRecordCursor implements RecordCursor {
        private final int columnCount;
        private final IntList columnSkewIndex;
        private final RostiRecord record;
        private final IntList symbolTableSkewIndex;
        private MessageBus bus;
        private SqlExecutionCircuitBreaker circuitBreaker;
        private long count;
        private long ctrl;
        private long ctrlStart;
        private int frameCount;
        private final SharedCursorHandover handover = new SharedCursorHandover();
        private PageFrameCursor frameCursor;
        private boolean isOpen;
        private boolean isRostiBuilt;
        private long pRostiBig;
        private RostiRecord recordB;
        private long shift;
        private long size;
        private long slots;

        public RostiRecordCursor(int columnCount, IntList columnSkewIndex, IntList symbolTableSkewIndex) {
            this.columnCount = columnCount;
            this.record = new RostiRecord(columnCount);
            this.symbolTableSkewIndex = symbolTableSkewIndex;
            this.columnSkewIndex = columnSkewIndex;
        }

        @Override
        public void calculateSize(SqlExecutionCircuitBreaker circuitBreaker, Counter counter) {
            buildRostiConditionally();

            if (count < size) {
                counter.add(size - count);
                count = size;
            }
        }

        @Override
        public void close() {
            if (handover.releasePrimary()) {
                closeUnderlying();
            }
        }

        void closeUnderlying() {
            CairoException.rethrowCleanupFailure(closeUnderlyingBestEffort(null));
        }

        @Nullable Throwable closeUnderlyingBestEffort(@Nullable Throwable failure) {
            if (isOpen) {
                isOpen = false;
                isRostiBuilt = false;
                failure = Misc.freeBestEffort(failure, frameAddressCache);
                final PageFrameCursor fc = this.frameCursor;
                this.frameCursor = null;
                failure = Misc.freeBestEffort(failure, fc);
                failure = shrinkRostiBestEffort(failure);
            }
            return failure;
        }

        @Nullable Throwable forceCloseBestEffort(@Nullable Throwable failure) {
            handover.clear();
            return closeUnderlyingBestEffort(failure);
        }

        @Override
        public Record getRecord() {
            return record;
        }

        @Override
        public Record getRecordB() {
            if (recordB != null) {
                return recordB;
            }
            return (recordB = new RostiRecord(columnCount));
        }

        @Override
        public SymbolTable getSymbolTable(int columnIndex) {
            return frameCursor.getSymbolTable(symbolTableSkewIndex.getQuick(columnIndex));
        }

        @Override
        public boolean hasNext() {
            buildRostiConditionally();
            while (count < size) {
                byte b = Unsafe.getByte(ctrl);
                if ((b & 0x80) != 0) {
                    ctrl++;
                    continue;
                }
                count++;
                record.of(slots + ((ctrl - ctrlStart) << shift));
                ctrl++;
                return true;
            }
            return false;
        }

        @Override
        public void longTopK(DirectLongLongSortedList list, int columnIndex) {
            buildRostiConditionally();
            final long offset = columnSkewIndex.getQuick(columnIndex);
            while (count < size) {
                byte b = Unsafe.getByte(ctrl);
                if ((b & 0x80) != 0) {
                    ctrl++;
                    continue;
                }
                count++;
                final long pRow = slots + ((ctrl - ctrlStart) << shift);
                final long v = Unsafe.getLong(pRow + offset);
                list.add(pRow, v);
                ctrl++;
            }
        }

        @Override
        public SymbolTable newSymbolTable(int columnIndex) {
            return frameCursor.newSymbolTable(symbolTableSkewIndex.getQuick(columnIndex));
        }

        public RostiRecordCursor of(
                RecordMetadata metadata,
                PageFrameCursor frameCursor,
                MessageBus bus,
                SqlExecutionCircuitBreaker circuitBreaker,
                MemoryTracker memoryTracker
        ) {
            this.frameCursor = frameCursor;
            this.isOpen = true;
            this.bus = bus;
            this.circuitBreaker = circuitBreaker;
            frameAddressCache.of(metadata, frameCursor);
            for (int i = 0; i < workerCount; i++) {
                final PageFrameMemoryPool pool = frameMemoryPools.getQuick(i);
                pool.setMemoryTracker(memoryTracker);
                pool.of(frameAddressCache);
            }
            // Note: only the per-worker page-frame pools are bound to the per-query tracker. The
            // Rosti hash tables (pRosti), which hold this operator's dominant, cardinality-scaled
            // allocation, are deliberately left on the global RSS counter: Rosti grows inside
            // native C with its own OOM path, so it cannot throw at the offending allocation site
            // the way the wired allocators do. A runaway keyed vectorized GROUP BY is therefore
            // backstopped by the global RSS limit, not the per-query limit. Wiring Rosti is a
            // follow-up (see the PR tradeoffs), consistent with how COPY TO is deferred.
            frameCount = 0;
            isRostiBuilt = false;
            return this;
        }

        @Override
        public long preComputedStateSize() {
            return isRostiBuilt ? 1 : 0;
        }

        @Override
        public void recordAt(Record record, long atRowId) {
            ((RostiRecord) record).of(atRowId);
        }

        @Override
        public long size() {
            return isRostiBuilt ? size : -1;
        }

        @Override
        public void toTop() {
            ctrl = ctrlStart = Rosti.getCtrl(pRostiBig);
            slots = Rosti.getSlots(pRostiBig);
            size = raf.getSize(pRostiBig);
            shift = Rosti.getSlotShift(pRostiBig);
            count = 0;
        }

        private void buildRosti() {
            // Consult the breaker before dispatching frames, so an empty base scan still observes cancellation.
            // Time-throttled so it checks cancellation/timeout unconditionally while bounding the
            // connection probe to once per window.
            circuitBreaker.statefulThrowExceptionIfTrippedTimeThrottledOrYield();
            final int vafCount = vafList.size();
            final RingQueue<VectorAggregateTask> queue = bus.getVectorAggregateQueue();
            final MPSequence pubSeq = bus.getVectorAggregatePubSeq();
            final QueryParallelFiberDispatcher dispatcher = bus.getQueryParallelFiberDispatcher();
            ownerLoop.of(dispatcher, circuitBreaker, progressState);
            ownerLoop.tryAcquirePublication();

            sharedCircuitBreaker.reset();
            startedCounter.set(0);
            doneLatch.reset();
            entryPool.clear();

            int queuedCount = 0;
            int ownCount = 0;
            int reclaimed = 0;
            int total = 0;
            int mergedCount = 0; // positive completed-task count; the latch counts down from zero

            final Worker worker = Worker.current();
            final int workerId = worker != null ? worker.getWorkerId() % workerCount : -1;

            try {
                PageFrame frame;
                while ((frame = frameCursor.next()) != null) {
                    frameAddressCache.add(frameCount++, frame);
                }

                // Covered frames decode their columns on the vector-aggregate
                // workers (PageFrameMemoryPool.navigateTo) over the shared
                // per-partition posting readers; freeze each reader so its mmaps
                // stay stable for the concurrent detached cursors. The add() loop
                // above already positioned + warmed them via the eager production
                // decode. unfreezeCoveredReaders() runs in the finally below, after
                // runWhatsLeft has drained the done-latch (so no worker is reading).
                frameAddressCache.freezeCoveredReaders();

                dispatch:
                for (int frameIndex = 0; frameIndex < frameCount; frameIndex++) {
                    final long frameRowCount = frameAddressCache.getFrameSize(frameIndex);
                    for (int vafIndex = 0; vafIndex < vafCount; vafIndex++) {
                        final VectorAggregateFunction vaf = vafList.getQuick(vafIndex);
                        // when column index = -1 we assume that vector function does not have value
                        // argument, and it can only derive count via memory size
                        final int valueColumnIndex = vaf.getColumnIndex();

                        if (!ownerLoop.hasPublication()) {
                            ownerLoop.checkBeforeHelping();
                            VectorAggregateEntry.aggregateUnsafe(
                                    workerId,
                                    oomCounter,
                                    nullKeyFrameCounter,
                                    frameIndex,
                                    frameRowCount,
                                    keyColumnIndex,
                                    valueColumnIndex,
                                    pRosti,
                                    frameMemoryPools,
                                    raf,
                                    vaf,
                                    perWorkerLocks,
                                    circuitBreaker
                            );
                            ownCount++;
                            total++;
                            continue;
                        }

                        while (true) {
                            ownerLoop.observeProgress();
                            if (aggregateError.hasError()) {
                                break dispatch;
                            }
                            long cursor = pubSeq.next();
                            if (cursor < 0) {
                                mergedCount = -doneLatch.getCount();
                                if (mergedCount == queuedCount || workStealingStrategy.shouldSteal(mergedCount)) {
                                    ownerLoop.checkBeforeHelping();
                                    VectorAggregateEntry.aggregateUnsafe(
                                            workerId,
                                            oomCounter,
                                            nullKeyFrameCounter,
                                            frameIndex,
                                            frameRowCount,
                                            keyColumnIndex,
                                            valueColumnIndex,
                                            pRosti,
                                            frameMemoryPools,
                                            raf,
                                            vaf,
                                            perWorkerLocks,
                                            circuitBreaker
                                    );
                                    ownCount++;
                                    total++;
                                    mergedCount = -doneLatch.getCount();
                                    break;
                                }
                                if (!ownerLoop.awaitProgress()) {
                                    ownerLoop.pause();
                                }
                            } else {
                                final VectorAggregateEntry entry = entryPool.next();
                                entry.of(
                                        frameIndex,
                                        frameRowCount,
                                        keyColumnIndex,
                                        valueColumnIndex,
                                        vaf,
                                        pRosti,
                                        frameMemoryPools,
                                        startedCounter,
                                        doneLatch,
                                        oomCounter,
                                        nullKeyFrameCounter,
                                        aggregateError,
                                        raf,
                                        perWorkerLocks,
                                        sharedCircuitBreaker,
                                        progressState
                                );
                                queue.get(cursor).of(entry);
                                pubSeq.done(cursor);
                                queuedCount++;
                                total++;
                                break;
                            }
                        }
                    }
                }
            } catch (Throwable th) {
                sharedCircuitBreaker.cancel();
                throw th;
            } finally {
                try {
                    ownerLoop.releasePublication();
                } finally {
                    reclaimed = runWhatsLeft(
                            bus.getVectorAggregateSubSeq(),
                            queue,
                            dispatcher,
                            ownerLoop,
                            aggregateError,
                            queuedCount,
                            reclaimed,
                            mergedCount,
                            workerId,
                            doneLatch,
                            circuitBreaker,
                            sharedCircuitBreaker,
                            workStealingStrategy
                    );
                    if (sharedCircuitBreaker.checkIfTrippedOrYield()) {
                        resetRostiMemorySize();
                    }
                    frameAddressCache.unfreezeCoveredReaders();
                    Misc.freeObjListAndKeepObjects(frameMemoryPools);
                }
            }

            if (oomCounter.get() > 0) {
                resetRostiMemorySize();
                throw CairoException.nonCritical()
                        .put("could not resize rosti hash table")
                        .setOutOfMemory(true);
            }

            if (aggregateError.hasError()) {
                aggregateError.throwError();
            }

            if (sharedCircuitBreaker.checkIfTrippedOrYield()) {
                // A tripped shared breaker with no recorded error means the dispatcher aborted
                // queued entries (quiesce); the rostis were reset above, so the query must fail
                // rather than return a partial aggregate.
                circuitBreaker.statefulThrowExceptionIfTrippedNoThrottleOrYield();
                throw CairoException.queryCancelled();
            }

            // merge maps only when cursor was fetched successfully
            // otherwise assume error and save CPU cycles
            pRostiBig = pRosti[0];
            try {
                // Frames whose key column holds no data were aggregated into the functions'
                // accumulators; move those values into the NULL key before each function wraps up.
                final boolean hasNullKeyFrames = nullKeyFrameCounter.get() > 0;
                if (hasNullKeyFrames) {
                    initNullKeyRosti();
                }
                if (pRosti.length > 1) {
                    LOG.debug().$("merging").$();

                    // due to uneven load distribution some rostis could be much bigger and some empty
                    long size = raf.getSize(pRostiBig);
                    for (int i = 1, n = pRosti.length; i < n; i++) {
                        long curSize = raf.getSize(pRosti[i]);
                        if (curSize > size) {
                            size = curSize;
                            pRostiBig = pRosti[i];
                        }
                    }

                    for (int j = 0; j < vafCount; j++) {
                        final VectorAggregateFunction vaf = vafList.getQuick(j);
                        for (int i = 0, n = pRosti.length; i < n; i++) {
                            if (pRostiBig == pRosti[i] || raf.getSize(pRosti[i]) < 1) {
                                continue;
                            }
                            circuitBreaker.statefulThrowExceptionIfTrippedNoThrottleOrYield();
                            long oldSize = Rosti.getAllocMemory(pRostiBig);
                            if (!vaf.merge(pRostiBig, pRosti[i])) {
                                resetRostiMemorySize();
                                throw CairoException.nonCritical()
                                        .put("could not merge rosti hash table")
                                        .setOutOfMemory(true);
                            }
                            raf.updateMemoryUsage(pRostiBig, oldSize);
                        }

                        circuitBreaker.statefulThrowExceptionIfTrippedNoThrottleOrYield();
                        if (hasNullKeyFrames) {
                            mergeNullKey(vaf);
                        }

                        // some wrapUp() methods can increase rosti size
                        long oldSize = Rosti.getAllocMemory(pRostiBig);
                        if (!vaf.wrapUp(pRostiBig)) {
                            resetRostiMemorySize();
                            throw CairoException.nonCritical()
                                    .put("could not wrap up rosti hash table")
                                    .setOutOfMemory(true);
                        }
                        raf.updateMemoryUsage(pRostiBig, oldSize);
                    }
                    circuitBreaker.statefulThrowExceptionIfTrippedNoThrottleOrYield();
                    for (int i = 0, n = pRosti.length; i < n; i++) {
                        if (pRostiBig == pRosti[i]) {
                            continue;
                        }

                        if (!raf.reset(pRosti[i], ROSTI_MINIMIZED_SIZE)) {
                            LOG.debug().$("couldn't minimize rosti memory [i=").$(i).$(",currentSize=").$(Rosti.getSize(pRosti[i])).I$();
                        }
                    }
                } else {
                    circuitBreaker.statefulThrowExceptionIfTrippedNoThrottleOrYield();
                    for (int j = 0; j < vafCount; j++) {
                        if (hasNullKeyFrames) {
                            mergeNullKey(vafList.getQuick(j));
                        }
                        // some wrapUp() methods can increase rosti size (e.g. inserting the null key)
                        long oldSize = Rosti.getAllocMemory(pRostiBig);
                        if (!vafList.getQuick(j).wrapUp(pRostiBig)) {
                            resetRostiMemorySize();
                            throw CairoException.nonCritical()
                                    .put("could not wrap up rosti hash table")
                                    .setOutOfMemory(true);
                        }
                        raf.updateMemoryUsage(pRostiBig, oldSize);
                    }
                }
            } catch (Throwable t) {
                resetRostiMemorySize();
                throw t;
            }

            toTop();

            LOG.info().$("done [total=").$(total)
                    .$(", ownCount=").$(ownCount)
                    .$(", reclaimed=").$(reclaimed)
                    .$(", queuedCount=").$(queuedCount).I$();
        }

        private void buildRostiConditionally() {
            if (!isRostiBuilt) {
                buildRosti();
                isRostiBuilt = true;
            }
        }

        // Initializes the NULL key of pNullKeyRosti with what the functions accumulated over frames
        // whose key column holds no data. The SIMD kernels aggregated those frames, as in a non-keyed
        // GROUP BY.
        private void initNullKeyRosti() {
            Rosti.clear(pNullKeyRosti);
            for (int i = 0, n = vafList.size(); i < n; i++) {
                vafList.getQuick(i).initNullKeyRosti(pNullKeyRosti);
            }
            // The initial values' key column holds the NULL key. Inserting it makes it the map's only
            // key, starting with the initial values that the functions have just set.
            final boolean isInserted = Rosti.keyedIntDistinct(pNullKeyRosti, Rosti.getInitialValueSlot(pNullKeyRosti, 0), 1);
            // An empty map takes its first key without growing, so it allocates nothing.
            assert isInserted;
        }

        // Merges the function's NULL key values from pNullKeyRosti into the result map, inserting the
        // NULL key if the map does not have it yet. Then clears the function's accumulators so that
        // its wrapUp() does not merge them into the NULL key a second time.
        private void mergeNullKey(VectorAggregateFunction vaf) {
            final long oldSize = Rosti.getAllocMemory(pRostiBig);
            if (!vaf.merge(pRostiBig, pNullKeyRosti)) {
                resetRostiMemorySize();
                throw CairoException.nonCritical()
                        .put("could not resize rosti hash table")
                        .setOutOfMemory(true);
            }
            raf.updateMemoryUsage(pRostiBig, oldSize);
            vaf.clear();
        }

        private class RostiRecord implements Record {
            private final ObjList<Long256Impl> longs256A;
            private final ObjList<Long256Impl> longs256B;
            private long pRow;

            public RostiRecord(int columnCount) {
                this.longs256A = new ObjList<>(columnCount);
                this.longs256B = new ObjList<>(columnCount);
            }

            @Override
            public long getDate(int col) {
                return getLong(col);
            }

            @Override
            public double getDouble(int col) {
                return Unsafe.getDouble(getValueAddress(col));
            }

            @Override
            public float getFloat(int col) {
                return 0;
            }

            @Override
            public byte getGeoByte(int col) {
                return getByte(col);
            }

            @Override
            public int getGeoInt(int col) {
                return getInt(col);
            }

            @Override
            public long getGeoLong(int col) {
                return getLong(col);
            }

            @Override
            public short getGeoShort(int col) {
                return getShort(col);
            }

            @Override
            public int getIPv4(int col) {
                return Unsafe.getInt(getValueAddress(col));
            }

            @Override
            public int getInt(int col) {
                return Unsafe.getInt(getValueAddress(col));
            }

            @Override
            public long getLong(int col) {
                return Unsafe.getLong(getValueAddress(col));
            }

            @Override
            public void getLong256(int col, CharSink<?> sink) {
                Long256Impl v = (Long256Impl) getLong256A(col);
                v.toSink(sink);
            }

            @Override
            public Long256 getLong256A(int col) {
                return getLong256Value(long256A(col), col);
            }

            @Override
            public Long256 getLong256B(int col) {
                return getLong256Value(long256B(col), col);
            }

            public Long256 getLong256Value(Long256 dst, int col) {
                dst.fromAddress(getValueAddress(col));
                return dst;
            }

            @Override
            public long getRowId() {
                return pRow;
            }

            @Override
            public short getShort(int col) {
                return 0;
            }

            @Override
            public CharSequence getStrA(int col) {
                return null;
            }

            @Override
            public CharSequence getStrB(int col) {
                return null;
            }

            @Override
            public int getStrLen(int col) {
                return 0;
            }

            @Override
            public CharSequence getSymA(int col) {
                return frameCursor.getSymbolTable(symbolTableSkewIndex.getQuick(col)).valueOf(getInt(col));
            }

            @Override
            public CharSequence getSymB(int col) {
                return frameCursor.getSymbolTable(symbolTableSkewIndex.getQuick(col)).valueBOf(getInt(col));
            }

            @Override
            public long getTimestamp(int col) {
                return getLong(col);
            }

            public void of(long pRow) {
                this.pRow = pRow;
            }

            private long getValueAddress(int column) {
                return pRow + columnSkewIndex.getQuick(column);
            }

            private Long256Impl long256A(int columnIndex) {
                if (longs256A.getQuiet(columnIndex) == null) {
                    longs256A.extendAndSet(columnIndex, new Long256Impl());
                }
                return longs256A.getQuick(columnIndex);
            }

            private Long256Impl long256B(int columnIndex) {
                if (longs256B.getQuiet(columnIndex) == null) {
                    longs256B.extendAndSet(columnIndex, new Long256Impl());
                }
                return longs256B.getQuick(columnIndex);
            }
        }
    }

    private class RostiSharedCursor implements RecordCursor {
        private final RostiRecordCursor.RostiRecord record;
        private long count;
        private long ctrl;
        private long ctrlStart;
        private boolean isBuilt;
        private boolean isOpen;
        private RostiRecordCursor.RostiRecord recordB;
        private long shift;
        private long size;
        private long slots;

        RostiSharedCursor() {
            this.record = cursor.new RostiRecord(cursor.columnCount);
        }

        @Override
        public void calculateSize(SqlExecutionCircuitBreaker circuitBreaker, Counter counter) {
            buildRostiConditionally();
            if (count < size) {
                counter.add(size - count);
                count = size;
            }
        }

        @Override
        public void close() {
            if (!isOpen) {
                return;
            }
            isOpen = false;
            if (cursor.handover.releaseShared()) {
                cursor.closeUnderlying();
            }
        }

        @Override
        public Record getRecord() {
            return record;
        }

        @Override
        public Record getRecordB() {
            if (recordB == null) {
                recordB = cursor.new RostiRecord(cursor.columnCount);
            }
            return recordB;
        }

        @Override
        public SymbolTable getSymbolTable(int columnIndex) {
            return cursor.getSymbolTable(columnIndex);
        }

        @Override
        public boolean hasNext() {
            buildRostiConditionally();
            while (count < size) {
                byte b = Unsafe.getByte(ctrl);
                if ((b & 0x80) != 0) {
                    ctrl++;
                    continue;
                }
                count++;
                record.of(slots + ((ctrl - ctrlStart) << shift));
                ctrl++;
                return true;
            }
            return false;
        }

        @Override
        public void longTopK(DirectLongLongSortedList list, int columnIndex) {
            buildRostiConditionally();
            final long offset = cursor.columnSkewIndex.getQuick(columnIndex);
            while (count < size) {
                byte b = Unsafe.getByte(ctrl);
                if ((b & 0x80) != 0) {
                    ctrl++;
                    continue;
                }
                count++;
                final long pRow = slots + ((ctrl - ctrlStart) << shift);
                final long v = Unsafe.getLong(pRow + offset);
                list.add(pRow, v);
                ctrl++;
            }
        }

        @Override
        public SymbolTable newSymbolTable(int columnIndex) {
            return cursor.newSymbolTable(columnIndex);
        }

        @Override
        public long preComputedStateSize() {
            return 0;
        }

        @Override
        public void recordAt(Record record, long atRowId) {
            ((RostiRecordCursor.RostiRecord) record).of(atRowId);
        }

        @Override
        public long size() {
            return isBuilt ? size : -1;
        }

        @Override
        public void toTop() {
            ctrlStart = Rosti.getCtrl(cursor.pRostiBig);
            ctrl = ctrlStart;
            slots = Rosti.getSlots(cursor.pRostiBig);
            shift = Rosti.getSlotShift(cursor.pRostiBig);
            size = raf.getSize(cursor.pRostiBig);
            count = 0;
        }

        private void buildRostiConditionally() {
            if (!isBuilt) {
                // isRostiBuilt and pRostiBig do not need to be volatile: both the primary cursor
                // and all shared cursors are driven by the same SQL execution thread currently, so there
                // is no cross-thread visibility concern.
                cursor.buildRostiConditionally();
                toTop();
                isBuilt = true;
            }
        }

        void of() {
            isBuilt = false;
            isOpen = true;
        }
    }
}
