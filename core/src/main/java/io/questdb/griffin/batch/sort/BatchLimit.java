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

package io.questdb.griffin.batch.sort;

import io.questdb.griffin.batch.BatchCopier;
import io.questdb.griffin.batch.BatchOpen;
import io.questdb.griffin.batch.BatchOperator;
import io.questdb.griffin.batch.BatchPipeline;
import io.questdb.griffin.batch.BatchRuntime;
import io.questdb.griffin.batch.BatchTraits;
import io.questdb.griffin.batch.BatchView;
import io.questdb.griffin.batch.DriverSegment;
import io.questdb.griffin.batch.scan.ScanAccess;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.sql.Function;
import io.questdb.cairo.sql.SymbolTable;
import io.questdb.cairo.sql.SymbolTableSource;
import io.questdb.cairo.sql.async.AsyncQueryErrorState;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.engine.LimitBounds;
import io.questdb.griffin.engine.functions.constants.ConstantFunction;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

/**
 * Passes the rows selected by {@link LimitBounds.Values}. Bounds from the end use the scan's size, read the tail of the
 * scan first, count the input's rows in a first read where a second read reads them again and skip to the tail in the
 * second, or keep the tail of a single pass in owned chunks. The LIMIT reaches the scan its input reads in order through
 * the access the input has to it, which it asks for as it opens, see {@link BatchOpen#getInputScanAccess()}.
 */
final class BatchLimit implements BatchOperator {
    private static final int CHUNK_ROW_COUNT = BatchRuntime.BATCH_ROW_COUNT;
    private final LimitBounds bounds;
    private final ObjList<BatchView> chunks = new ObjList<>();
    private final int columnCount;
    private final BatchCopier copier;
    private final ObjList<BatchView> freeChunks = new ObjList<>();
    private final long fixedRowBytes;
    private final boolean isInlineSafe;
    private final boolean isScanRowCount;
    private final ObjList<BatchView> laterChunks = new ObjList<>();
    // the access of the input to the scan it reads in order, or null
    private @Nullable ScanAccess access;
    private int chunkRowCount;
    private long dropLastRowCount;
    private int emitChunk;
    private long emitRowCount;
    private int emitRowLo;
    private int freeChunkRowCount;
    private SymbolTableSource input;
    private boolean isLagging;
    private boolean isRetained;
    // whether the open scan already bounds its rows to [skipRowCount, skipRowCount + takeRowCount)
    private boolean isScanLimited;
    // whether the scan serves its morsels from its tail in this execution, see ScanAccess#openTail
    private boolean isTailRead;
    private long keepRowCount;
    private long laterRowCount;
    private boolean tailComplete;
    private int tailOrdinal;
    private MemoryTracker memoryTracker;
    private long retainedRowCount;
    // the error of the last row that failed, which lies before the rows retained since
    private final AsyncQueryErrorState rowError = new AsyncQueryErrorState();
    private long skipLeft;
    private long skipRowCount;
    private long takeLeft;
    private long takeRowCount;

    /**
     * With {@code isScanRowCount}, every row of the scan the input reads reaches the input, so the scan serves the row
     * range of the bounds directly, see {@link ScanAccess#limitRows}, unless a bound counts from an end that the scan
     * cannot tell without reading rows, or the input reads a small table whole and gives no access to its scan.
     */
    BatchLimit(LimitBounds bounds, BatchCopier copier, int columnCount, boolean isScanRowCount) {
        this.bounds = bounds;
        this.copier = copier;
        this.columnCount = columnCount;
        this.fixedRowBytes = copier.fixedRowBytes();
        this.isScanRowCount = isScanRowCount;
        this.isInlineSafe = isConstantLimitInlineSafe(bounds, isScanRowCount);
    }

    private static boolean isConstantLimitInlineSafe(LimitBounds bounds, boolean isScanRowCount) {
        if (bounds.isWaiting()) {
            return false;
        }
        final Function loFn = bounds.getLoFunction();
        final Function hiFn = bounds.getHiFunction();
        if (!(loFn instanceof ConstantFunction) || (hiFn != null && !(hiFn instanceof ConstantFunction))) {
            return false;
        }
        final boolean hasHi = hiFn != null;
        long lo = loFn.getLong(null);
        long hi = hasHi ? hiFn.getLong(null) : 0;
        if (!hasHi) {
            hi = 0;
        } else {
            lo = LimitBounds.loOf(lo, hi);
        }
        final boolean isDescending = LimitBounds.isDescending(lo, hi);
        final long first = isDescending ? hi : lo;
        final long second = isDescending ? lo : hi;
        if (first < 0 || second < 0) {
            return false;
        }
        final long take = second - first;
        if (take < 0 || take > BatchPipeline.INLINE_MAX_ROWS) {
            return false;
        }
        final int maxSkip = isScanRowCount ? BatchPipeline.INLINE_FILTER_MAX_INPUT_ROWS : BatchPipeline.INLINE_MAX_ROWS;
        return first <= maxSkip;
    }

    @Override
    public void close() {
        final Throwable failure = Misc.freeObjListBestEffort(release(null), freeChunks);
        freeChunks.clear();
        CairoException.rethrowCleanupFailure(Misc.freeBestEffort(failure, bounds));
    }

    @Override
    public long demand(long outputRows) {
        if (isRetained || keepRowCount > 0) {
            // a tail reads its whole input
            return Long.MAX_VALUE;
        }
        final long take = Math.min(takeLeft, outputRows);
        return take > Long.MAX_VALUE - skipLeft ? Long.MAX_VALUE : skipLeft + take;
    }

    @Override
    public long enoughRows(long outputRows) {
        return demand(outputRows);
    }

    @Override
    public Progress execute(BatchView input, BatchView output) {
        if (!isRetained) {
            final int rowCount = input.getRowCount();
            if (rowCount == 0) {
                output.setRowCount(0);
                return keepRowCount == 0 && takeLeft == 0 && !isScanLimited ? Progress.FINISHED : Progress.NEED_INPUT;
            }
            int rowLo = 0;
            if (skipLeft > 0) {
                if (skipLeft >= rowCount) {
                    skipLeft -= rowCount;
                    output.setRowCount(0);
                    return Progress.NEED_INPUT;
                }
                rowLo = (int) skipLeft;
                skipLeft = 0;
            }
            if (keepRowCount == 0) {
                final int taken = (int) Math.min(rowCount - rowLo, takeLeft);
                output.slice(input, rowLo, taken);
                takeLeft -= taken;
                return takeLeft == 0 && !isScanLimited ? Progress.FINISHED : Progress.NEED_INPUT;
            }
            beginTailMorsel();
            if (!isLagging) {
                final long needed = keepRowCount - laterRowCount;
                if (needed <= 0) {
                    rowLo = rowCount;
                } else if (needed < rowCount - rowLo) {
                    rowLo = (int) (rowCount - needed);
                }
            }
            retain(input, rowLo, rowCount);
            if (!isLagging) {
                while (hasPassedChunk()) {
                    dropFirstChunk();
                }
                if (isTailRead && !tailComplete && retainedRowCount + laterRowCount >= keepRowCount) {
                    access.stopAfter(tailOrdinal);
                    tailComplete = true;
                }
                output.setRowCount(0);
                return Progress.NEED_INPUT;
            }
        }
        // a lagging limit passes each chunk on once keepRowCount newer rows follow it, one chunk per output
        isRetained = hasPassedChunk();
        if (isRetained) {
            final BatchView chunk = chunks.getQuick(0);
            output.slice(chunk, 0, chunk.getRowCount());
            dropFirstChunk();
            isRetained = hasPassedChunk();
            return isRetained ? Progress.HAVE_MORE_OUTPUT : Progress.NEED_INPUT;
        }
        output.setRowCount(0);
        return Progress.NEED_INPUT;
    }

    @Override
    public Progress finish(BatchView output) {
        if (keepRowCount == 0) {
            output.setRowCount(0);
            return Progress.FINISHED;
        }
        if (emitRowCount < 0) {
            for (int i = laterChunks.size() - 1; i >= 0; i--) {
                chunks.add(laterChunks.getQuick(i));
            }
            laterChunks.clear();
            retainedRowCount += laterRowCount;
            laterRowCount = 0;
            if (rowError.hasError() && retainedRowCount < keepRowCount) {
                rowError.throwError();
            }
            emitRowLo = isLagging ? 0 : (int) Math.max(0, retainedRowCount - keepRowCount);
            emitRowCount = Math.max(0, retainedRowCount - dropLastRowCount - emitRowLo);
        }
        if (emitRowCount == 0) {
            output.setRowCount(0);
            return Progress.FINISHED;
        }
        final BatchView chunk = chunks.getQuick(emitChunk++);
        final int emitted = (int) Math.min(emitRowCount, chunk.getRowCount() - emitRowLo);
        output.slice(chunk, emitRowLo, emitted);
        emitRowLo = 0;
        emitRowCount -= emitted;
        return emitRowCount > 0 ? Progress.HAVE_MORE_OUTPUT : Progress.FINISHED;
    }

    @Override
    public int getColumnCount() {
        return columnCount;
    }

    @Override
    public boolean hasDeferredProjection(boolean hasDeferredInput) {
        return hasDeferredInput;
    }

    @Override
    public boolean isInlineSafe() {
        return isInlineSafe;
    }

    @Override
    public boolean isInlineReady(int maxInlineRows) {
        if (!isInlineSafe || keepRowCount > 0 || isTailRead || takeRowCount > maxInlineRows) {
            return false;
        }
        return skipRowCount <= maxInlineRows && skipRowCount <= maxInlineRows - takeRowCount;
    }

    @Override
    public BatchTraits traits() {
        return PhysicalLimit.TRAITS;
    }

    @Override
    public SymbolTable getSymbolTable(int columnIndex) {
        return input.getSymbolTable(columnIndex);
    }

    /**
     * Under a query memory limit a LIMIT from the end that reads no tail counts its input first, when the input can
     * count, and skips to the tail as it reads the input again: two passes keep no rows. Without a limit the single
     * pass keeps the tail.
     */
    @Override
    public boolean prepareInput() {
        if (!isTailRead && keepRowCount > 0 && !isLagging && memoryTracker != null && memoryTracker.hasLimit() && canCount()) {
            resolveCount(access.countRows());
        }
        return takeLeft != 0;
    }

    private boolean canCount() {
        return access != null && access.canCount();
    }

    private void resolveCount(long size) {
        skipLeft = Math.max(0, size - keepRowCount);
        takeLeft = Math.max(0, size - dropLastRowCount - skipLeft);
        keepRowCount = 0;
    }

    @Override
    public SymbolTable newSymbolTable(int columnIndex) {
        return input.newSymbolTable(columnIndex);
    }

    @Override
    public void beginOpen(SymbolTableSource input, long inputSize, BatchOpen open) throws SqlException {
        this.input = input;
        access = open.getInputScanAccess();
        memoryTracker = open.getExecutionContext().getMemoryTracker();
        bounds.initFunctions(input, open.getExecutionContext());
        if (bounds.isWaiting()) {
            open.await(resumed -> openBounds(resumed, inputSize));
        } else {
            openBounds(open, inputSize);
        }
    }

    private void openBounds(BatchOpen open, long inputSize) throws SqlException {
        bounds.evaluate();
        resolve(bounds.getValues().getLo(), bounds.getValues().getHi(), inputSize);
        if (freeChunkRowCount != chunkRowCount) {
            // the buffers of a chunk first allocate room for the rows it holds
            Misc.freeObjListAndClear(freeChunks);
            freeChunkRowCount = chunkRowCount;
        }
        for (int i = 0, n = freeChunks.size(); i < n; i++) {
            freeChunks.getQuick(i).open(memoryTracker);
        }
        reset();
        if (access != null && wantsTail() && access.openTail(open.getExecutionContext())) {
            isTailRead = true;
            tailOrdinal = -1;
            if (isScanRowCount && access.canLimitRows() && dropLastRowCount < keepRowCount) {
                // the rows of the scan from its end that the limit takes, and no others
                access.limitRows(dropLastRowCount, keepRowCount);
                keepRowCount -= dropLastRowCount;
                dropLastRowCount = 0;
            }
        }
    }

    /**
     * Whether the LIMIT reads the tail of the scan first: it keeps rows from the end, and it cannot count them, or the
     * rows it keeps fit the query's memory limit.
     */
    private boolean wantsTail() {
        if (isLagging || keepRowCount == 0) {
            return false;
        }
        final long available = memoryTracker != null ? memoryTracker.getAvailableBytes() : Long.MAX_VALUE;
        if (!canCount() || available == Long.MAX_VALUE) {
            return true;
        }
        // With one survivor per morsel, up to keepRowCount separately allocated chunks remain live.
        return fixedRowBytes >= 0 && keepRowCount <= Math.max(available, 0) / (2 * Math.max(1, fixedRowBytes)) / chunkRowCount;
    }

    @Override
    public @Nullable Throwable release(@Nullable Throwable failure) {
        recycleChunks();
        for (int i = 0, n = freeChunks.size(); i < n; i++) {
            failure = freeChunks.getQuick(i).release(failure);
        }
        memoryTracker = null;
        input = null;
        access = null;
        return bounds.release(failure);
    }

    /**
     * The rows of the bounds over {@code inputSize} rows, resolved as legacy's LIMIT cursor resolves its size.
     */
    @Override
    public long reportedSize(long inputSize) {
        final long lo = bounds.getValues().getLo();
        final long hi = bounds.getValues().getHi();
        if (lo == hi) {
            return 0;
        }
        long rowLo = lo;
        long rowHi = hi;
        if (lo < 0 || hi < 0) {
            if (inputSize < 0) {
                return -1;
            }
            rowLo = lo < 0 ? Math.max(0, inputSize + lo) : lo;
            rowHi = inputSize + hi;
        }
        if (inputSize >= 0) {
            rowHi = Math.min(rowHi, inputSize);
        }
        return rowLo >= rowHi ? 0 : inputSize >= 0 ? rowHi - rowLo : -1;
    }

    @Override
    public long rowBound(long inputBound) {
        return bounds.getValues().getRowBound(inputBound);
    }

    @Override
    public boolean isForwardSliceOnly() {
        return keepRowCount == 0;
    }

    @Override
    public boolean isLimit() {
        return true;
    }

    /**
     * Whether the LIMIT keeps the last rows of its input and passes none on before the end.
     */
    @Override
    public boolean keepsLastRows() {
        return keepRowCount > 0 && !isLagging;
    }

    /**
     * Takes the error of a row of the input, which fails the query only when too few rows follow it, and drops the rows
     * before it.
     */
    @Override
    public void passError(AsyncQueryErrorState error) {
        assert keepsLastRows();
        if (isTailRead) {
            beginTailMorsel();
            // the scan reads the morsels before the row last
            access.stopAfter(tailOrdinal);
            tailComplete = true;
        }
        freeChunks.addAll(chunks);
        chunks.clear();
        retainedRowCount = 0;
        rowError.copyFrom(error);
    }

    /**
     * Puts the retained rows of the morsels before that of the last batch, which follow it in the scan, aside.
     */
    private void beginTailMorsel() {
        if (isTailRead && access.deliveredOrdinal() != tailOrdinal) {
            for (int i = chunks.size() - 1; i >= 0; i--) {
                laterChunks.add(chunks.getQuick(i));
            }
            laterRowCount += retainedRowCount;
            retainedRowCount = 0;
            chunks.clear();
            tailOrdinal = access.deliveredOrdinal();
        }
    }

    /**
     * Whether keepRowCount newer rows follow the first chunk.
     */
    private boolean hasPassedChunk() {
        return chunks.size() > 0 && retainedRowCount - chunks.getQuick(0).getRowCount() >= keepRowCount - laterRowCount;
    }

    private void dropFirstChunk() {
        final BatchView chunk = chunks.getQuick(0);
        retainedRowCount -= chunk.getRowCount();
        chunks.remove(0);
        freeChunks.add(chunk);
    }

    private void recycleChunks() {
        freeChunks.addAll(laterChunks);
        laterChunks.clear();
        laterRowCount = 0;
        isTailRead = false;
        tailComplete = false;
        freeChunks.addAll(chunks);
        chunks.clear();
        retainedRowCount = 0;
        rowError.clear();
    }

    /**
     * Rows to skip, then either rows to take or the last {@link #keepRowCount} rows less the last
     * {@link #dropLastRowCount}; a lagging limit passes each row on once that many newer rows follow it.
     */
    private void resolve(long lo, long hi, long inputSize) {
        skipRowCount = 0;
        takeRowCount = Long.MAX_VALUE;
        keepRowCount = 0;
        dropLastRowCount = 0;
        isLagging = false;
        isScanLimited = false;
        final boolean canUseSize = isScanRowCount && !(lo >= 0 && hi >= 0) && (lo >= 0 || access == null || access.canLimitRows());
        final long size = !canUseSize ? -1 : access != null ? access.calculateSize() : inputSize;
        if (lo == hi) {
            takeRowCount = 0;
        } else if (lo >= 0 && hi >= 0) {
            skipRowCount = lo;
            takeRowCount = hi - lo;
        } else if (size >= 0) {
            final long rowLo = lo < 0 ? Math.max(0, size + lo) : lo;
            final long rowHi = size + hi;
            skipRowCount = rowLo;
            takeRowCount = rowHi > rowLo ? rowHi - rowLo : 0;
        } else if (hi == Long.MIN_VALUE) {
            takeRowCount = 0;
        } else if (lo >= 0 || lo == Long.MIN_VALUE) {
            skipRowCount = Math.max(lo, 0);
            keepRowCount = dropLastRowCount = -hi;
            isLagging = true;
        } else {
            keepRowCount = -lo;
            dropLastRowCount = -hi;
        }
        if (isScanRowCount && access != null && access.canLimitRows() && keepRowCount == 0) {
            final long rowHi = takeRowCount > Long.MAX_VALUE - skipRowCount ? Long.MAX_VALUE : skipRowCount + takeRowCount;
            access.limitRows(skipRowCount, rowHi);
            skipRowCount = 0;
            isScanLimited = takeRowCount > 0 && access.isExactRowLimit();
        }
        // a chunk of more rows than the limit keeps would hold rows it has dropped
        chunkRowCount = isLagging ? CHUNK_ROW_COUNT : (int) Math.min(CHUNK_ROW_COUNT, keepRowCount);
        if (keepRowCount == 0 && !isScanLimited && skipRowCount > 0) {
            if (input instanceof BatchMerge merge) {
                merge.setSkipRows(skipRowCount);
                skipRowCount = 0;
            } else if (skipRowCount >= ParallelMergeInput.SKIP_HEAVY_THRESHOLD
                    && input instanceof DriverSegment segment
                    && segment.getRows().getInput() instanceof ParallelMergeInput parallelMerge
                    && parallelMerge.canSkipSingleStream(segment)) {
                parallelMerge.setSkipRows(skipRowCount, takeRowCount);
                skipRowCount = 0;
            }
        }
    }

    private void retain(BatchView input, int rowLo, int rowHi) {
        final boolean defer = input.canRetainDeferred();
        while (rowLo < rowHi) {
            BatchView chunk = chunks.size() > 0 ? chunks.getLast() : null;
            if (chunk == null || chunk.getRowCount() == chunkRowCount
                    || (defer ? !chunk.hasSameProjection(input) : chunk.deferredProjection != null)) {
                if (freeChunks.size() > 0) {
                    chunk = freeChunks.popLast();
                } else {
                    chunk = new BatchView(columnCount, chunkRowCount);
                    chunk.open(memoryTracker);
                }
                chunks.add(chunk);
                if (defer) {
                    chunk.setRowCount(0);
                } else {
                    copier.clear(chunk);
                    chunk.deferredProjection = null;
                }
            }
            final int count = Math.min(rowHi - rowLo, chunkRowCount - chunk.getRowCount());
            if (defer) {
                chunk.appendDeferred(input, rowLo, rowLo + count);
            } else {
                copier.append(input, rowLo, rowLo + count, chunk);
            }
            retainedRowCount += count;
            rowLo += count;
        }
    }

    private void reset() {
        recycleChunks();
        isRetained = false;
        skipLeft = skipRowCount;
        takeLeft = takeRowCount;
        emitChunk = 0;
        emitRowCount = -1;
    }
}
