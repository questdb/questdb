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

package io.questdb.griffin.engine.join;

import io.questdb.PropertyKey;
import io.questdb.cairo.AbstractRecordCursorFactory;
import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnTypes;
import io.questdb.cairo.RecordArray;
import io.questdb.cairo.RecordSink;
import io.questdb.cairo.sql.DelegatingRecord;
import io.questdb.cairo.sql.DelegatingRecordCursor;
import io.questdb.cairo.sql.Record;
import io.questdb.cairo.sql.RecordCursor;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.cairo.sql.SqlExecutionCircuitBreaker;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.vm.MemoryCARWImpl;
import io.questdb.griffin.PlanSink;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.engine.LimitOverflowException;
import io.questdb.griffin.engine.SharedCursorHandover;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.Numbers;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

/**
 * Copies the rows of its base into a record array as a cursor first reads them and replays the copy after every
 * rewind, so a parent that rewinds its input computes the base rows once per execution. A strict factory gives random
 * access to the copied rows to a parent that relies on their row ids, fails with a limit error when the copy does not
 * fit, and can copy rows in batches ahead of the reads, for a parent that reads every row. A lax factory only saves
 * work: when the copy does not fit, or another allocation of the query needs its memory, it frees the copy and streams
 * the base, see {@link LaxRecordCursor}. A shared factory, which is strict, also serves the copy to further readers
 * through shared cursors, see {@link #getSharedCursor}: each reads the rows the cursor copied and copies the next base
 * rows itself, so the base computes its rows once per execution for all of them.
 */
public class MaterializedRecordCursorFactory extends AbstractRecordCursorFactory {
    // Coordinates the shared lifecycle of the primary cursor and any shared cursors reading the copy.
    private final SharedCursorHandover handover = new SharedCursorHandover();
    private final boolean isShared;
    private final boolean isStrict;
    private RecordCursorFactory base;
    private DelegatingRecordCursor cursor;
    private ObjList<SharedRecordCursor> sharedCursors;

    /**
     * Consumes the base on entry, including on failure; see the constructor that may share the copy.
     */
    public MaterializedRecordCursorFactory(
            CairoConfiguration configuration,
            RecordCursorFactory base,
            RecordSink recordSink,
            boolean isStrict,
            boolean hasJoinBudget,
            boolean isCopiedInBatches
    ) {
        this(configuration, base, recordSink, isStrict, hasJoinBudget, isCopiedInBatches, false);
    }

    /**
     * Consumes the base on entry, including on failure. A copy with the join budget holds what a full-fat join's
     * value pages may hold; one without it stands in for the storage of a stream GROUP BY and, like the map of a
     * hash GROUP BY, only the query memory limit bounds it. A shared copy is strict and copies no rows in batches.
     */
    public MaterializedRecordCursorFactory(
            CairoConfiguration configuration,
            RecordCursorFactory base,
            RecordSink recordSink,
            boolean isStrict,
            boolean hasJoinBudget,
            boolean isCopiedInBatches,
            boolean isShared
    ) {
        this(configuration, base, recordSink, isStrict, hasJoinBudget, isCopiedInBatches, isShared, false);
    }

    /**
     * Consumes the base on entry, including on failure. A lax copy that streams its first pass copies the rows only
     * from the first rewind, for a parent that may read its input only once, see {@link LaxRecordCursor}. It holds at
     * most one value page of a full-fat join: a replay saves only the base's work per row, so a copy of many rows can
     * cost more than the passes over the base it saves. Past the page the copy frees its rows, and each rewind reads the
     * base again.
     */
    public MaterializedRecordCursorFactory(
            CairoConfiguration configuration,
            RecordCursorFactory base,
            RecordSink recordSink,
            boolean isStrict,
            boolean hasJoinBudget,
            boolean isCopiedInBatches,
            boolean isShared,
            boolean isFirstPassStreamed
    ) {
        super(base.getMetadata());
        assert !isShared || isStrict && !isCopiedInBatches;
        assert !isFirstPassStreamed || !isStrict;
        this.base = base;
        this.isStrict = isStrict;
        this.isShared = isShared;
        CachedRecordArray rows = null;
        try {
            // The copy grows from the light join's value page, so a small base costs little memory.
            final long pageSize = configuration.getSqlHashJoinValuePageSize();
            final long maxBytes = isFirstPassStreamed
                    ? Numbers.ceilPow2(pageSize)
                    : hasJoinBudget ? Numbers.ceilPow2(pageSize) * configuration.getSqlHashJoinValueMaxPages() : Long.MAX_VALUE;
            rows = new CachedRecordArray(
                    base.getMetadata(),
                    recordSink,
                    Math.min(configuration.getSqlHashJoinLightValuePageSize(), pageSize),
                    maxBytes,
                    isStrict
            );
            cursor = isStrict ? new MaterializedRecordCursor(rows, maxBytes, isCopiedInBatches, isShared ? handover : null) : new LaxRecordCursor(rows, isFirstPassStreamed, maxBytes / rows.getMinRowSize());
        } catch (Throwable th) {
            Misc.free(rows, th);
            Misc.free(this, th);
            throw th;
        }
    }

    @Override
    public RecordCursorFactory getBaseFactory() {
        return base;
    }

    @Override
    public RecordCursor getCursor(SqlExecutionContext executionContext) throws SqlException {
        if (isShared) {
            if (handover.acquirePrimary()) {
                cursor.toTop();
                return cursor;
            }
            try {
                return openCursor(executionContext);
            } catch (Throwable th) {
                handover.abortPrimary();
                throw th;
            }
        }
        return openCursor(executionContext);
    }

    @Override
    public int getScanDirection() {
        return base.getScanDirection();
    }

    /**
     * A reader of the rows the cursor copies, from the first, which copies the next base row itself whenever it reads
     * past the copy. Whichever consumer (primary or shared) opens first opens the underlying cursor, which remains open
     * until every open consumer has closed.
     */
    @Override
    public RecordCursor getSharedCursor(SqlExecutionContext executionContext, int sharedId) throws SqlException {
        if (!isShared) {
            return super.getSharedCursor(executionContext, sharedId);
        }
        assert sharedId > 0;
        final MaterializedRecordCursor primary = (MaterializedRecordCursor) cursor;
        if (sharedCursors == null) {
            sharedCursors = new ObjList<>();
        }
        final int idx = sharedId - 1;
        SharedRecordCursor shared = sharedCursors.getQuiet(idx);
        if (shared == null) {
            shared = new SharedRecordCursor(primary);
            sharedCursors.extendAndSet(idx, shared);
        }
        assert !shared.isOpen;
        final boolean alreadyOpen = handover.acquireShared();
        if (!alreadyOpen) {
            try {
                openCursor(executionContext);
            } catch (Throwable th) {
                if (handover.releaseShared()) {
                    primary.closeUnderlyingBestEffort(th);
                }
                throw th;
            }
        }
        shared.of();
        return shared;
    }

    @Override
    public boolean isNonDeterministic() {
        return base.isNonDeterministic();
    }

    // A strict copy replays its rows on every rewind. A lax one streams its base once it frees its copy, so a rewind
    // then runs the base again.
    @Override
    public boolean isRewindRecomputing() {
        return !isStrict && base.isRewindRecomputing();
    }

    @Override
    public boolean recordCursorSupportsRandomAccess() {
        return isStrict;
    }

    @Override
    public boolean supportsSharedCursors() {
        return isShared;
    }

    @Override
    public void toPlan(PlanSink sink) {
        sink.type("Materialize");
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

    @Override
    protected void _close() {
        final RecordCursorFactory base = this.base;
        this.base = null;
        final DelegatingRecordCursor cursor = this.cursor;
        this.cursor = null;
        final ObjList<SharedRecordCursor> sharedCursors = this.sharedCursors;
        this.sharedCursors = null;
        Throwable failure = Misc.freeObjListBestEffort(null, sharedCursors);
        handover.clear();
        if (cursor instanceof MaterializedRecordCursor materializedCursor) {
            failure = materializedCursor.forceCloseBestEffort(failure);
        } else {
            failure = Misc.freeBestEffort(failure, cursor);
        }
        failure = Misc.freeBestEffort(failure, base);
        CairoException.rethrowCleanupFailure(failure);
    }

    private RecordCursor openCursor(SqlExecutionContext executionContext) throws SqlException {
        final RecordCursor baseCursor = base.getCursor(executionContext);
        try {
            cursor.of(baseCursor, executionContext);
            return cursor;
        } catch (Throwable th) {
            Misc.free(baseCursor, th);
            throw th;
        }
    }

    private static class CacheLimitException extends CairoException {
        private CacheLimitException() {
            setOutOfMemory(true);
        }
    }

    /**
     * Memory that grows as {@link MemoryCARWImpl} does and fails with a {@link CacheLimitException} when it and its
     * sibling would together exceed {@code maxBytes}, or, unless strict, when memory runs out.
     */
    private static class CacheMemory extends MemoryCARWImpl {
        private final boolean isStrict;
        private final CacheLimitException limitExceeded = new CacheLimitException();
        private final long maxBytes;
        private CacheMemory sibling;

        private CacheMemory(long pageSize, long maxBytes, boolean isStrict, @Nullable CacheMemory sibling) {
            super(pageSize, Integer.MAX_VALUE, MemoryTag.NATIVE_RECORD_CHAIN);
            this.maxBytes = maxBytes;
            this.isStrict = isStrict;
            if (sibling != null) {
                this.sibling = sibling;
                sibling.sibling = this;
            }
        }

        @Override
        protected long reallocateMemory(long currentBaseAddress, long currentSize, long newSize) {
            if (newSize + sibling.size() > maxBytes) {
                // The allocator retries an exact page count before giving up its speculative doubling.
                throw limitExceeded;
            }
            try {
                return super.reallocateMemory(currentBaseAddress, currentSize, newSize);
            } catch (CairoException e) {
                if (e.isOutOfMemory() && !isStrict) {
                    throw limitExceeded;
                }
                throw e;
            }
        }
    }

    private static class CachedRecordArray extends RecordArray {
        private CachedRecordArray(ColumnTypes columnTypes, RecordSink recordSink, long pageSize, long maxBytes, boolean isStrict) {
            this(columnTypes, recordSink, new CacheMemory(Math.max(pageSize >> 4, Long.BYTES), maxBytes, isStrict, null), pageSize, maxBytes, isStrict);
        }

        private CachedRecordArray(ColumnTypes columnTypes, RecordSink recordSink, CacheMemory offsets, long pageSize, long maxBytes, boolean isStrict) {
            super(columnTypes, recordSink, new CacheMemory(pageSize, maxBytes, isStrict, offsets), offsets);
        }

        // The bytes a row takes at least: its fixed-size values and, with var-size values, their offsets and its own.
        private long getMinRowSize() {
            return varOffset > 0 ? fixOffset + varOffset + Long.BYTES : Math.max(fixOffset, 1);
        }

        private Record newRecord() {
            return newChainRecord();
        }
    }

    /**
     * Streams its base on the first pass, copying each row as a side effect, and replays the copy after a rewind, so a
     * parent that reads its input twice, such as a negative LIMIT or a keyed FILL, computes the base once. The parent
     * reads the base's record on the first pass and never the copy, so any thread may free the copy then: while the
     * cursor copies, it is a {@link MemoryTracker.Reclaimer} of the query's tracker, and an allocation that would pass a
     * memory limit frees the copy before it fails. Once the copy is freed or reaches its page budget, the cursor streams
     * the base, and a rewind runs the base again. A cursor that streams its first pass copies nothing until the first
     * rewind, after which it copies as it reads: a nested loop that reads its slave once, for a single master row,
     * then holds no copy and counts the slave as the base does. A first pass that streams more rows than the copy can
     * hold starts no copy at all.
     */
    private static class LaxRecordCursor implements DelegatingRecordCursor, MemoryTracker.Reclaimer {
        // The cursor reads the base and copies its rows; a thread that runs out of memory may free the copy.
        private static final int STATE_COPYING = 0;
        // The cursor reads the copy, which no thread may free meanwhile, and then the base again, unless the copy holds
        // every row of the base.
        private static final int STATE_REPLAYING = 1;
        // The cursor reads the base and holds no copy.
        private static final int STATE_STREAMING = 2;
        // Held while the owner copies a row or a thread frees the copy. A monitor, since C2 may keep a stale
        // Thread.currentThread() once the owner's fiber moves to another carrier. Nothing may yield or read the base
        // while holding it, see MemoryTracker.Reclaimer.
        private final Object copyLock = new Object();
        private final boolean isFirstPassStreamed;
        // The most rows the copy can hold, each taking at least its fixed-size part.
        private final long maxRowCount;
        private final DelegatingRecord record = new DelegatingRecord();
        private final RecordArray rows;
        private RecordCursor baseCursor;
        private Record baseRecord;
        private boolean isBaseExhausted;
        // Whether the cursor read the base since it opened, which a rewind needs to end the first pass, see toTop().
        private boolean isBaseRead;
        // Set while the cursor streams its first pass, which the first rewind after a read ends by starting the copy.
        private boolean isCopyDeferred;
        // Set under copyLock while the owner copies a row, see reclaim().
        private boolean isOwnerCopying;
        // Whether a thread may free the copy, from startReclaims() to stopReclaims(), which turns it off under copyLock.
        // A thread that took the cursor from the tracker before stopReclaims() removed it may call reclaim() later, and
        // finds it off. While it is off, the owner copies without the lock.
        private volatile boolean isReclaimable;
        private @Nullable MemoryTracker memoryTracker;
        // A thread that frees the copy writes it under copyLock, as the owner does while the cursor is a reclaimer.
        // The owner reads it without the lock to choose its path, and again under the lock before it touches the copy.
        private volatile int state;
        // The rows the cursor read from the base while it streamed, row by row or as calculateSize() and skipRows()
        // pass them, which the rewind that ends the first pass reads to decide whether to copy.
        private long streamedRowCount;

        private LaxRecordCursor(RecordArray rows, boolean isFirstPassStreamed, long maxRowCount) {
            this.rows = rows;
            this.isFirstPassStreamed = isFirstPassStreamed;
            this.maxRowCount = maxRowCount;
        }

        @Override
        public void calculateSize(SqlExecutionCircuitBreaker circuitBreaker, Counter counter) {
            if (state == STATE_REPLAYING) {
                rows.calculateSize(circuitBreaker, counter);
                if (isBaseExhausted) {
                    return;
                }
                copyAgain();
            }
            while (state == STATE_COPYING) {
                if (!copyNext()) {
                    return;
                }
                if (circuitBreaker != null) {
                    circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                }
                counter.inc();
            }
            stopReclaims();
            isBaseRead = true;
            final long countBefore = counter.get();
            baseCursor.calculateSize(circuitBreaker, counter);
            streamedRowCount += counter.get() - countBefore;
        }

        @Override
        public void close() {
            final RecordCursor baseCursor = this.baseCursor;
            this.baseCursor = null;
            baseRecord = null;
            record.of(null);
            stopReclaims();
            memoryTracker = null;
            Throwable failure = Misc.freeBestEffort(null, baseCursor);
            failure = Misc.freeBestEffort(failure, rows);
            CairoException.rethrowCleanupFailure(failure);
        }

        @Override
        public Record getRecord() {
            return record;
        }

        @Override
        public Record getRecordB() {
            throw new UnsupportedOperationException();
        }

        @Override
        public SymbolTable getSymbolTable(int columnIndex) {
            return baseCursor.getSymbolTable(columnIndex);
        }

        @Override
        public boolean hasNext() {
            if (state == STATE_REPLAYING) {
                if (rows.hasNext()) {
                    return true;
                }
                if (isBaseExhausted) {
                    return false;
                }
                copyAgain();
            }
            if (state == STATE_COPYING) {
                return copyNext();
            }
            // A thread may have freed the copy since the last row.
            stopReclaims();
            isBaseRead = true;
            if (baseCursor.hasNext()) {
                streamedRowCount++;
                return true;
            }
            return false;
        }

        @Override
        public SymbolTable newSymbolTable(int columnIndex) {
            return baseCursor.newSymbolTable(columnIndex);
        }

        @Override
        public void of(RecordCursor baseCursor, SqlExecutionContext executionContext) {
            memoryTracker = executionContext.getMemoryTracker();
            rows.clear();
            rows.setMemoryTracker(memoryTracker);
            rows.setSymbolTableResolver(baseCursor);
            this.baseCursor = baseCursor;
            baseRecord = baseCursor.getRecord();
            record.of(baseRecord);
            isBaseExhausted = false;
            isBaseRead = false;
            streamedRowCount = 0;
            isCopyDeferred = isFirstPassStreamed;
            if (isCopyDeferred) {
                state = STATE_STREAMING;
            } else {
                state = STATE_COPYING;
                startReclaims();
            }
        }

        @Override
        public long preComputedStateSize() {
            return state == STATE_STREAMING ? baseCursor.preComputedStateSize() : rows.size();
        }

        // Frees the copy for a thread whose allocation would pass a memory limit. The owner that copies a row frees the
        // copy itself when the row passes the limit, see copyNext(), so it skips the copy here.
        @Override
        public void reclaim() {
            synchronized (copyLock) {
                if (!isOwnerCopying && isReclaimable && state == STATE_COPYING) {
                    freeCopy();
                }
            }
        }

        // The copy holds the rows of the base, so the base's answer stands for it.
        @Override
        public boolean isKnownEmpty() {
            return baseCursor.isKnownEmpty();
        }

        @Override
        public void recordAt(Record record, long atRowId) {
            throw new UnsupportedOperationException();
        }

        @Override
        public boolean isSizeCheap() {
            return baseCursor == null || baseCursor.isSizeCheap();
        }

        @Override
        public long size() {
            return baseCursor.size();
        }

        @Override
        public long sizeEstimate() {
            return baseCursor != null ? baseCursor.sizeEstimate() : -1;
        }

        @Override
        public long sizeUpperBound() {
            return baseCursor != null ? baseCursor.sizeUpperBound() : -1;
        }

        @Override
        public void skipRows(Counter rowCount, long maxRowsAfterSkip) {
            while (state != STATE_STREAMING && rowCount.get() > 0 && hasNext()) {
                rowCount.dec();
            }
            if (state == STATE_STREAMING) {
                stopReclaims();
                final long requestedRowCount = rowCount.get();
                isBaseRead |= requestedRowCount > 0;
                baseCursor.skipRows(rowCount, maxRowsAfterSkip);
                streamedRowCount += requestedRowCount - rowCount.get();
            }
        }

        @Override
        public void toTop() {
            stopReclaims();
            if (state == STATE_STREAMING) {
                baseCursor.toTop();
                isBaseExhausted = false;
                // A rewind before the first read, such as a LIMIT's, knows nothing of the rows: a copy from there would
                // save a pass over rows that fit the copy and waste up to a page of copying on rows that do not, and
                // only a row count of the base, which nothing holds before the read, tells the two apart. The copy
                // waits for a read instead, so the cursor reads the base no more often than a nested loop without the
                // copy, which reads it again for each master row.
                if (isCopyDeferred && isBaseRead) {
                    isCopyDeferred = false;
                    // the fixed-size parts of the first pass's rows alone would overflow the copy
                    if (streamedRowCount <= maxRowCount) {
                        copyAgain();
                    }
                }
            } else {
                // The copied rows first, then the base from where it stopped, see hasNext().
                state = STATE_REPLAYING;
                rows.toTop();
                record.of(rows.getRecord());
            }
        }

        // Goes on copying the base after a replay of the rows copied so far, or starts the copy after a first pass that
        // streamed the base.
        private void copyAgain() {
            state = STATE_COPYING;
            record.of(baseRecord);
            startReclaims();
        }

        // Reads the next base row and copies it, unless a thread freed the copy or the row does not fit, when the cursor
        // streams from then on.
        private boolean copyNext() {
            if (!baseCursor.hasNext()) {
                isBaseExhausted = true;
                stopReclaims();
                return false;
            }
            if (isReclaimable) {
                synchronized (copyLock) {
                    isOwnerCopying = true;
                    try {
                        copyRow();
                    } finally {
                        isOwnerCopying = false;
                    }
                }
            } else {
                copyRow();
            }
            if (state == STATE_STREAMING) {
                stopReclaims();
            }
            return true;
        }

        private void copyRow() {
            try {
                if (state == STATE_COPYING) {
                    rows.put(baseRecord);
                }
            } catch (CacheLimitException e) {
                freeCopy();
            }
        }

        // Frees the copy under copyLock. A thread that waits for the lock to free the copy itself then tries its
        // allocation again, so the free counts before the lock goes: a Resource Group tracker sees it once published.
        private void freeCopy() {
            rows.clear();
            MemoryTracker.publishResourceMemoryCurrentThread();
            state = STATE_STREAMING;
        }

        // Turned on before the tracker hands the cursor out. The owner copies meanwhile, so a thread may free the copy
        // as soon as it finds reclaims on.
        private void startReclaims() {
            assert !isReclaimable;
            if (memoryTracker != null) {
                isReclaimable = true;
                if (!memoryTracker.addReclaimer(this)) {
                    isReclaimable = false;
                }
            }
        }

        // No thread frees the copy once this returns: one that is freeing it finishes first, and one that took the cursor
        // from the tracker before the removal finds reclaims off.
        private void stopReclaims() {
            if (isReclaimable) {
                memoryTracker.removeReclaimer(this);
                synchronized (copyLock) {
                    isReclaimable = false;
                }
            }
        }
    }

    /**
     * Copies each base row as the parent first reads it, the parent reading the copy, and replays the copy after every
     * rewind. A copy past its page budget fails the query, as one past the memory limit does.
     */
    private static class MaterializedRecordCursor implements DelegatingRecordCursor {
        private static final int COPY_BATCH_ROWS = 256;
        private final @Nullable SharedCursorHandover handover;
        private final boolean isCopiedInBatches;
        private final long maxBytes;
        private final RecordArray rows;
        private RecordCursor baseCursor;
        private Record baseRecord;
        private boolean isBaseExhausted;

        private MaterializedRecordCursor(
                RecordArray rows,
                long maxBytes,
                boolean isCopiedInBatches,
                @Nullable SharedCursorHandover handover
        ) {
            this.rows = rows;
            this.maxBytes = maxBytes;
            this.isCopiedInBatches = isCopiedInBatches;
            this.handover = handover;
        }

        @Override
        public void calculateSize(SqlExecutionCircuitBreaker circuitBreaker, Counter counter) {
            rows.calculateSize(circuitBreaker, counter);
            while (copyNext()) {
                if (circuitBreaker != null) {
                    circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                }
                counter.inc();
                rows.hasNext();
            }
        }

        @Override
        public void close() {
            if (handover != null && !handover.releasePrimary()) {
                return;
            }
            closeUnderlying();
        }

        void closeUnderlying() {
            CairoException.rethrowCleanupFailure(closeUnderlyingBestEffort(null));
        }

        @Nullable Throwable closeUnderlyingBestEffort(@Nullable Throwable failure) {
            final RecordCursor baseCursor = this.baseCursor;
            this.baseCursor = null;
            baseRecord = null;
            failure = Misc.freeBestEffort(failure, baseCursor);
            failure = Misc.freeBestEffort(failure, rows);
            return failure;
        }

        @Nullable Throwable forceCloseBestEffort(@Nullable Throwable failure) {
            if (handover != null) {
                handover.clear();
            }
            return closeUnderlyingBestEffort(failure);
        }

        @Override
        public Record getRecord() {
            return rows.getRecord();
        }

        @Override
        public Record getRecordB() {
            return rows.getRecordB();
        }

        @Override
        public SymbolTable getSymbolTable(int columnIndex) {
            return baseCursor.getSymbolTable(columnIndex);
        }

        @Override
        public boolean hasNext() {
            return rows.hasNext() || hasNextFromBase();
        }

        @Override
        public SymbolTable newSymbolTable(int columnIndex) {
            return baseCursor.newSymbolTable(columnIndex);
        }

        @Override
        public void of(RecordCursor baseCursor, SqlExecutionContext executionContext) {
            rows.clear();
            rows.setMemoryTracker(executionContext.getMemoryTracker());
            rows.setSymbolTableResolver(baseCursor);
            baseRecord = baseCursor.getRecord();
            isBaseExhausted = false;
            this.baseCursor = baseCursor;
        }

        @Override
        public long preComputedStateSize() {
            return rows.size();
        }

        @Override
        public void recordAt(Record record, long atRowId) {
            rows.recordAt(record, atRowId);
        }

        @Override
        public boolean isSizeCheap() {
            return baseCursor == null || baseCursor.isSizeCheap();
        }

        @Override
        public long size() {
            return baseCursor.size();
        }

        @Override
        public long sizeEstimate() {
            return baseCursor != null ? baseCursor.sizeEstimate() : -1;
        }

        @Override
        public long sizeUpperBound() {
            return baseCursor != null ? baseCursor.sizeUpperBound() : -1;
        }

        @Override
        public void skipRows(Counter rowCount, long maxRowsAfterSkip) {
            while (rowCount.get() > 0 && hasNext()) {
                rowCount.dec();
            }
        }

        @Override
        public void toTop() {
            rows.toTop();
        }

        private boolean copyNext() {
            if (isBaseExhausted || !baseCursor.hasNext()) {
                isBaseExhausted = true;
                return false;
            }
            try {
                rows.put(baseRecord);
            } catch (CacheLimitException e) {
                throw LimitOverflowException.instance()
                        .put("materialized rows exceed the memory limit [maxBytes=").put(maxBytes)
                        .put("] (raise ").put(PropertyKey.CAIRO_SQL_HASH_JOIN_VALUE_MAX_PAGES.getPropertyPath()).put(')');
            }
            return true;
        }

        private boolean hasNextFromBase() {
            if (isCopiedInBatches) {
                //noinspection StatementWithEmptyBody
                for (int i = 0; i < COPY_BATCH_ROWS && copyNext(); i++) {
                }
                return rows.hasNext();
            }
            if (!copyNext()) {
                return false;
            }
            // Positions the record at the row that copyNext() appended.
            final boolean hasRow = rows.hasNext();
            assert hasRow;
            return true;
        }
    }

    /**
     * A reader of the rows of a shared copy, see {@link #getSharedCursor}, with its own position and records. It reads
     * the base's symbol tables through the cursor that copies the rows.
     */
    private class SharedRecordCursor implements RecordCursor {
        private final MaterializedRecordCursor primary;
        private final Record recordA;
        private final Record recordB;
        private final CachedRecordArray rows;
        private boolean isOpen;
        private long rowIndex;

        private SharedRecordCursor(MaterializedRecordCursor primary) {
            this.primary = primary;
            this.rows = (CachedRecordArray) primary.rows;
            this.recordA = rows.newRecord();
            this.recordB = rows.newRecord();
        }

        @Override
        public void calculateSize(SqlExecutionCircuitBreaker circuitBreaker, Counter counter) {
            while (primary.copyNext()) {
                if (circuitBreaker != null) {
                    circuitBreaker.statefulThrowExceptionIfTrippedOrYield();
                }
            }
            counter.add(rows.size() - rowIndex);
            rowIndex = rows.size();
        }

        @Override
        public void close() {
            if (!isOpen) {
                return;
            }
            isOpen = false;
            if (handover.releaseShared()) {
                primary.closeUnderlying();
            }
        }

        @Override
        public Record getRecord() {
            return recordA;
        }

        @Override
        public Record getRecordB() {
            return recordB;
        }

        @Override
        public SymbolTable getSymbolTable(int columnIndex) {
            return primary.getSymbolTable(columnIndex);
        }

        @Override
        public boolean hasNext() {
            if (rowIndex < rows.size() || primary.copyNext()) {
                rows.recordAtRowIndex(recordA, rowIndex++);
                return true;
            }
            return false;
        }

        @Override
        public boolean isSizeCheap() {
            return primary.isSizeCheap();
        }

        @Override
        public SymbolTable newSymbolTable(int columnIndex) {
            return primary.newSymbolTable(columnIndex);
        }

        @Override
        public long preComputedStateSize() {
            return 0;
        }

        @Override
        public void recordAt(Record record, long atRowId) {
            rows.recordAt(record, atRowId);
        }

        @Override
        public long size() {
            return primary.size();
        }

        @Override
        public void toTop() {
            rowIndex = 0;
        }

        void of() {
            rowIndex = 0;
            isOpen = true;
        }
    }
}
