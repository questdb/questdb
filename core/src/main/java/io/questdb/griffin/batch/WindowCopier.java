/*+*****************************************************************************
 *     ___                  _   ____  ____
 *    / _ \ _   _  ___  ___| |_|  _ \| __ )
 *   | | | | | | |/ _ \/ __| __| | | |  _ \
 *   | |_| | |_| |  __/\__ \ |_| |_| | |_) |
 *    \__\_\__,_|\___||___/\__|____/|____/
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

import io.questdb.griffin.batch.scan.PooledStorage;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.sql.RecordMetadata;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.griffin.batch.kernel.NativeExpressions;
import io.questdb.griffin.batch.kernel.NativePipelines;
import io.questdb.griffin.batch.kernel.NativeRowBatch;
import io.questdb.std.IntList;
import io.questdb.std.LongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Unsafe;
import org.jetbrains.annotations.Nullable;

/**
 * Releases window storage at {@link BatchLease#accept} by copying only the columns owned by a
 * {@link PooledStorage} window into pooled {@link NativeOutputs} when all copies taken from that
 * window together stay within one quarter of the window's bytes.
 * <p>
 * Mapped native pages ({@code SnapshotPages}) and operator-owned buffers ({@link BufferPool}) are
 * never window-copied, except that sparse indexed selections ({@code <= ~5.5%} selectivity) on
 * parallel multi-driver delivery are densified into driver-owned pooled {@link NativeOutputs} when
 * consumer demand exceeds one batch ({@code enoughRows > BatchRuntime.BATCH_ROW_COUNT}) to
 * eliminate serial consumer cache misses; batches with row ids, deferred projections, or cell
 * errors keep their pages as they are; out-of-memory failures while copying or densifying fall
 * back cleanly to keeping the original pages.
 */
final class WindowCopier implements QuietCloseable {
    private static final int DENSE_CHECK_ROWS = BatchRuntime.BATCH_ROW_COUNT / 4;
    // Match-to-match inverse selectivity threshold (~5.5%, catching <= 5% filters while skipping >= 10% in O(1))
    private static final long SPARSE_INV_SELECTIVITY = 18L;
    // Maximum bytes copied when densifying a sparse indexed batch on driver threads
    private static final long SPARSE_MAX_COPY_BYTES = 256L * 1024L;
    private static final int SPARSE_MIN_ROWS = 4;
    private static final long SPARSE_MIN_SPAN = 256L;
    private final ObjList<BatchMapping> borrowedMappings = new ObjList<>();
    private final ObjList<NativeOutputs> borrowedOutputs = new ObjList<>();
    private final KeptDriver copier;
    private final IntList dataColumns = new IntList();
    private final KeptBlock descriptors;
    private final IntList mappingColumns = new IntList();
    private final LongList mappingSrcAddrs = new LongList();
    private final ObjList<BatchMapping> windowMappings = new ObjList<>();
    private final ObjList<PooledStorage> windows = new ObjList<>();
    private @Nullable SqlExecutionContext context;
    private volatile long densifiedBytes;
    private @Nullable RecordMetadata metadata;
    private @Nullable PlanAnalysis metrics;
    private @Nullable BufferPool pool;
    private @Nullable MemoryTracker tracker;

    WindowCopier(@Nullable ExecutionMemory memory) {
        this.descriptors = new KeptBlock(memory);
        this.copier = new KeptDriver(memory, MemoryTag.NATIVE_DEFAULT) {
            @Override
            public long create(long allocator) {
                return NativePipelines.createRowCopier(allocator);
            }

            @Override
            public void destroy(long address) {
                NativePipelines.destroyRowCopier(address);
            }

            @Override
            public void renew(long address, long excess) {
                NativePipelines.renewRowCopier(address, excess);
            }
        };
    }

    @Override
    public void close() {
        copier.close();
        descriptors.destroy();
        context = null;
        metadata = null;
        pool = null;
        tracker = null;
    }

    /**
     * Copies small window-owned columns of {@code view} where the window's cumulative copies fit
     * within one quarter of the window's bytes, then retains all remaining owners on {@code lease}.
     */
    void copySmallWindows(BatchView view, BatchLease lease, boolean isParallelDelivery, long enoughRows) {
        final int rowCount = view.getRowCount();
        if (rowCount == 0 || metadata == null || pool == null
                || view.hasRowIds() || view.deferredProjection != null || view.hasRowErrors()) {
            view.retainColumns(lease);
            return;
        }
        final int columnCount = view.getColumnCount();
        final boolean isDensifyEligible = isParallelDelivery && enoughRows > BatchRuntime.BATCH_ROW_COUNT;
        windows.clear();
        boolean hasIndexedNonWindow = false;
        for (int i = 0; i < columnCount; i++) {
            final ColumnView col = view.getColumn(i);
            final BufferOwner dataOwner = col.getDataOwner();
            if (dataOwner instanceof PooledStorage w) {
                if (windows.indexOf(w) < 0) {
                    windows.add(w);
                }
            } else if (isDensifyEligible && !hasIndexedNonWindow && rowCount >= SPARSE_MIN_ROWS
                    && col.getIndexAddress() != 0 && !col.isConstant()
                    && col.getLayout() != ColumnView.LAYOUT_ABSENT
                    && col.getLayout() != ColumnView.LAYOUT_UNREAD) {
                hasIndexedNonWindow = true;
            }
            final BufferOwner mappingOwner = col.getMappingOwner();
            if (mappingOwner instanceof PooledStorage w && windows.indexOf(w) < 0) {
                windows.add(w);
            }
        }
        if (windows.size() == 0 && !hasIndexedNonWindow) {
            view.retainColumns(lease);
            return;
        }
        Throwable failure = null;
        try {
            if (hasIndexedNonWindow) {
                tryDensifySparseColumns(view, columnCount, rowCount);
            }
            for (int wi = 0, wn = windows.size(); wi < wn; wi++) {
                tryReleaseWindow(view, columnCount, rowCount, windows.getQuick(wi));
            }
            view.retainColumns(lease);
        } catch (Throwable th) {
            failure = th;
            for (int i = 0; i < columnCount; i++) {
                view.getColumn(i).ofAbsent();
            }
        } finally {
            windows.clear();
            failure = releaseBorrowed(failure);
            if (failure != null) {
                CairoException.rethrowCleanupFailure(failure);
            }
        }
    }

    long getDensifiedBytes() {
        return densifiedBytes;
    }

    void open(SqlExecutionContext context, RecordMetadata metadata, BufferPool pool) {
        this.context = context;
        this.densifiedBytes = 0L;
        this.tracker = context.getMemoryTracker();
        this.metadata = metadata;
        this.metrics = PlanAnalysis.metricsOf(context);
        this.pool = pool;
    }

    void release() {
        metrics = null;
        copier.release();
        descriptors.release();
        context = null;
        metadata = null;
        pool = null;
        tracker = null;
    }

    private static long minColumnBytes(int type, int rowCount) {
        if (!ColumnType.isVarSize(type)) {
            final int width = ColumnType.sizeOf(type);
            return (long) rowCount * (width > 0 ? width : 1L);
        }
        return switch (ColumnType.tagOf(type)) {
            case ColumnType.VARCHAR -> (long) rowCount * 16L;
            case ColumnType.ARRAY -> (long) (rowCount + 1) * 16L;
            default -> (long) (rowCount + 1) * 8L;
        };
    }

    private @Nullable Throwable releaseBorrowed(@Nullable Throwable failure) {
        for (int i = borrowedOutputs.size() - 1; i >= 0; i--) {
            final NativeOutputs outputs = borrowedOutputs.getQuick(i);
            try {
                failure = outputs.allocation.release(failure);
            } catch (Throwable th) {
                failure = Misc.foldCleanupFailure(failure, th);
            }
        }
        borrowedOutputs.clear();
        for (int i = borrowedMappings.size() - 1; i >= 0; i--) {
            final BatchMapping mapping = borrowedMappings.getQuick(i);
            try {
                failure = mapping.allocation.release(failure);
            } catch (Throwable th) {
                failure = Misc.foldCleanupFailure(failure, th);
            }
        }
        borrowedMappings.clear();
        return failure;
    }

    private @Nullable Throwable releaseWindowMappings(@Nullable Throwable failure) {
        for (int i = windowMappings.size() - 1; i >= 0; i--) {
            try {
                failure = windowMappings.getQuick(i).allocation.release(failure);
            } catch (Throwable th) {
                failure = Misc.foldCleanupFailure(failure, th);
            }
        }
        windowMappings.clear();
        return failure;
    }

    private static void stopCopying(PooledStorage w, @Nullable PooledStorage pages) {
        w.stopCopying();
        if (pages != null) {
            pages.stopCopying();
        }
    }

    private static boolean tryChargeCopy(PooledStorage w, @Nullable PooledStorage pages, long totalWritten, long wLimit, long pLimit) {
        if (pages == null) {
            return w.tryChargeCopiedBytes(totalWritten, wLimit);
        }
        if (w.tryChargeCopiedBytes(totalWritten, wLimit)) {
            pages.addCopiedBytesIfRunning(totalWritten);
            return true;
        }
        if (!w.isCopyStopped() && pages.tryChargeCopiedBytes(totalWritten, pLimit)) {
            return w.addCopiedBytesIfRunning(totalWritten);
        }
        return false;
    }

    private void tryReleaseWindow(BatchView view, int columnCount, int rowCount, PooledStorage w) {
        final long wCur = w.getCopiedBytes();
        if (wCur < 0L) {
            return;
        }
        final BufferOwner rawPages = w.getPages();
        final PooledStorage pages = rawPages instanceof PooledStorage p ? p : null;
        final long wCap = w.getCapacity();
        final long wBytes = Math.max(wCap, w.getRowBytes());
        final long wLimit = wCap >>> 2;
        final long pCap = pages != null ? pages.getCapacity() : 0L;
        final long pLimit = pCap >>> 2;
        final long pCur = pages != null ? pages.getCopiedBytes() : -1L;
        final long wRem = Math.max(0L, wLimit - wCur);
        final long pRem = pages != null && pCur >= 0L ? Math.max(0L, pLimit - pCur) : 0L;
        final long budget = Math.max(wRem, pRem);
        if (budget <= 0) {
            stopCopying(w, pages);
            return;
        }
        dataColumns.clear();
        mappingColumns.clear();
        mappingSrcAddrs.clear();
        long fixedMinBytes = 0;
        ColumnView sampleCol = null;
        for (int c = 0; c < columnCount; c++) {
            final ColumnView col = view.getColumn(c);
            if (col.getDataOwner() == w) {
                if (col.getLayout() == ColumnView.LAYOUT_ABSENT || col.getLayout() == ColumnView.LAYOUT_UNREAD) {
                    continue;
                }
                if (col.getRecordFields() != null || col.hasRowErrors() || col.isAuxOnlyVarchar()) {
                    stopCopying(w, pages);
                    return;
                }
                final int type = metadata.getColumnType(c);
                final short tag = ColumnType.tagOf(type);
                if (tag == ColumnType.RECORD || tag == ColumnType.CURSOR || tag == ColumnType.UNDEFINED) {
                    stopCopying(w, pages);
                    return;
                }
                fixedMinBytes += minColumnBytes(type, rowCount);
                dataColumns.add(c);
                if (sampleCol == null && !col.isConstant()) {
                    sampleCol = col;
                }
            } else if (col.getMappingOwner() == w) {
                if (col.getLayout() == ColumnView.LAYOUT_ABSENT || col.getLayout() == ColumnView.LAYOUT_UNREAD) {
                    continue;
                }
                mappingColumns.add(c);
                final long indexAddr = col.getIndexAddress();
                if (indexAddr != 0 && mappingSrcAddrs.indexOf(indexAddr) < 0) {
                    mappingSrcAddrs.add(indexAddr);
                }
            }
        }
        // Decide for the window, not one batch: when a full-ish batch already selects > 1/4 of
        // its physical row span in `w`, copying early batches before later batches keep `w` would
        // waste CPU and hold both copies and `w` at once. Exception: a compact late-materialized
        // `w` that pins a much larger underlying `ChunkStorage` (`pCap > 4 * max(wCap, wRowBytes)`).
        // Unfiltered contiguous windows (`!w.isPacked() && sampleCol.isIdentity()`) never copy
        // even when a small first window pins a larger full-row-group `ChunkStorage`.
        if (sampleCol != null) {
            final boolean isPinsMuchLargerPages = pages != null && pCap > (wBytes << 2);
            if (sampleCol.isIdentity()) {
                if (sampleCol.getIdentityStep() != 0 && (!isPinsMuchLargerPages || !w.isPacked())) {
                    stopCopying(w, pages);
                    return;
                }
            } else if (!isPinsMuchLargerPages && rowCount >= DENSE_CHECK_ROWS) {
                final long idxAddr = sampleCol.getIndexAddress();
                int prev = Unsafe.getInt(idxAddr);
                int minRow = prev;
                int maxRow = prev;
                boolean isInc = true;
                boolean isDec = true;
                final int samples = Math.min(rowCount, 16);
                for (int s = 1; s < samples; s++) {
                    final int pos = (int) ((long) s * (rowCount - 1) / (samples - 1));
                    final int r = Unsafe.getInt(idxAddr + ((long) pos << 2));
                    if (r <= prev) {
                        isInc = false;
                    }
                    if (r >= prev) {
                        isDec = false;
                    }
                    if (r < minRow) {
                        minRow = r;
                    }
                    if (r > maxRow) {
                        maxRow = r;
                    }
                    prev = r;
                }
                if (isInc || isDec) {
                    final long span = (long) maxRow - minRow + 1L;
                    if ((long) rowCount * 4L > span) {
                        stopCopying(w, pages);
                        return;
                    }
                }
            }
        }
        final long mappingBytes = (long) mappingSrcAddrs.size() * ((long) rowCount << 2);
        if (fixedMinBytes + mappingBytes > budget) {
            stopCopying(w, pages);
            return;
        }
        final long dataBudget = budget - mappingBytes;
        NativeOutputs rows = null;
        long copiedDataBytes = 0;
        if (dataColumns.size() > 0) {
            try {
                rows = pool.takeOutputs(NativeOutputs.Kind.ROWS);
                final long copierHandle = copier.open(context);
                final int dataColCount = dataColumns.size();
                final long descAddr = descriptors.get((long) dataColCount * NativeExpressions.COLUMN_DESC_SIZE, tracker);
                for (int k = 0; k < dataColCount; k++) {
                    final int colIdx = dataColumns.getQuick(k);
                    view.getColumn(colIdx).describe(descAddr + (long) k * NativeExpressions.COLUMN_DESC_SIZE, metadata.getColumnType(colIdx));
                }
                if (!NativePipelines.copyBounded(copierHandle, descAddr, dataColCount, rowCount, dataBudget, rows.getAddress())) {
                    final NativeOutputs skipped = rows;
                    rows = null;
                    CairoException.rethrowCleanupFailure(skipped.allocation.release(null));
                    stopCopying(w, pages);
                    return;
                }
                copiedDataBytes = NativeRowBatch.writtenBytes(rows.getAddress());
                if (copiedDataBytes + mappingBytes > budget) {
                    final NativeOutputs skipped = rows;
                    rows = null;
                    CairoException.rethrowCleanupFailure(skipped.allocation.release(null));
                    stopCopying(w, pages);
                    return;
                }
            } catch (Throwable th) {
                Throwable failure = (th instanceof CairoException e && e.isOutOfMemory()) ? null : th;
                if (rows != null) {
                    try {
                        failure = rows.allocation.release(failure);
                    } catch (Throwable cleanup) {
                        failure = Misc.foldCleanupFailure(failure, cleanup);
                    }
                }
                if (th instanceof CairoException e && e.isOutOfMemory()) {
                    stopCopying(w, pages);
                    CairoException.rethrowCleanupFailure(failure);
                    return;
                }
                CairoException.rethrowCleanupFailure(failure);
                return;
            }
        }
        windowMappings.clear();
        if (mappingSrcAddrs.size() > 0) {
            try {
                final long copyBytes = (long) rowCount << 2;
                for (int i = 0, n = mappingSrcAddrs.size(); i < n; i++) {
                    final BatchMapping mapping = pool.takeMapping(rowCount);
                    windowMappings.add(mapping);
                    if (mapping.getCapacity() < rowCount) {
                        mapping.setCapacity(rowCount);
                    }
                    Unsafe.copyMemory(mappingSrcAddrs.getQuick(i), mapping.getAddress(), copyBytes);
                    mapping.setPos(rowCount);
                }
            } catch (Throwable th) {
                Throwable failure = (th instanceof CairoException e && e.isOutOfMemory()) ? null : th;
                failure = releaseWindowMappings(failure);
                if (rows != null) {
                    try {
                        failure = rows.allocation.release(failure);
                    } catch (Throwable cleanup) {
                        failure = Misc.foldCleanupFailure(failure, cleanup);
                    }
                }
                if (th instanceof CairoException e && e.isOutOfMemory()) {
                    stopCopying(w, pages);
                    CairoException.rethrowCleanupFailure(failure);
                    return;
                }
                CairoException.rethrowCleanupFailure(failure);
                return;
            }
        }
        final long totalWritten = copiedDataBytes + mappingBytes;
        if (!tryChargeCopy(w, pages, totalWritten, wLimit, pLimit)) {
            Throwable failure = releaseWindowMappings(null);
            if (rows != null) {
                failure = rows.allocation.release(failure);
            }
            stopCopying(w, pages);
            CairoException.rethrowCleanupFailure(failure);
            return;
        }
        // Commit: replace window-owned columns and mappings with copied pooled outputs.
        if (metrics != null) {
            metrics.addMetric(PlanAnalysis.Metric.WINDOW_COPIED_BYTES, totalWritten);
        }
        if (rows != null) {
            borrowedOutputs.add(rows);
            final long batchAddr = rows.getAddress();
            for (int k = 0, n = dataColumns.size(); k < n; k++) {
                final int colIdx = dataColumns.getQuick(k);
                final ColumnView col = view.getColumn(colIdx);
                final BufferOwner symOwner = col.getSymbolOwner();
                col.ofDescriptor(NativeRowBatch.column(batchAddr, k), rows.allocation, col.getSymbolTable());
                col.setSymbolOwner(symOwner);
            }
        }
        if (windowMappings.size() > 0) {
            for (int i = 0, n = windowMappings.size(); i < n; i++) {
                borrowedMappings.add(windowMappings.getQuick(i));
            }
            for (int i = 0, n = mappingColumns.size(); i < n; i++) {
                final ColumnView col = view.getColumn(mappingColumns.getQuick(i));
                final long indexAddr = col.getIndexAddress();
                if (indexAddr != 0) {
                    final int idx = mappingSrcAddrs.indexOf(indexAddr);
                    col.mapIndexed(windowMappings.getQuick(idx));
                } else {
                    col.mapIdentity(col.getIdentityStart(), col.getIdentityStep());
                }
            }
            windowMappings.clear();
        } else if (mappingColumns.size() > 0) {
            for (int i = 0, n = mappingColumns.size(); i < n; i++) {
                final ColumnView col = view.getColumn(mappingColumns.getQuick(i));
                col.mapIdentity(col.getIdentityStart(), col.getIdentityStep());
            }
        }
        for (int c = 0; c < columnCount; c++) {
            final ColumnView col = view.getColumn(c);
            final int layout = col.getLayout();
            if ((layout == ColumnView.LAYOUT_ABSENT || layout == ColumnView.LAYOUT_UNREAD)
                    && (col.getDataOwner() == w || col.getMappingOwner() == w)) {
                if (layout == ColumnView.LAYOUT_UNREAD) {
                    col.ofUnread();
                } else {
                    col.ofAbsent();
                }
                col.setDataOwner(null);
            }
        }
    }

    /**
     * Compacts sparsely selected (<= ~5% pass rate) indexed non-window columns on the driver thread into
     * pooled dense {@link NativeOutputs} before publishing to the serial consumer, avoiding random L3/DRAM
     * cache misses on the consumer while falling back cleanly on OOM or budget overflow.
     */
    private void tryDensifySparseColumns(BatchView view, int columnCount, int rowCount) {
        dataColumns.clear();
        long fixedMinBytes = 0L;
        long lastIdxAddr = 0L;
        boolean isLastIdxSparse = false;
        for (int c = 0; c < columnCount; c++) {
            final ColumnView col = view.getColumn(c);
            if (col.getDataOwner() instanceof PooledStorage) {
                continue;
            }
            final int layout = col.getLayout();
            if (layout == ColumnView.LAYOUT_ABSENT || layout == ColumnView.LAYOUT_UNREAD || layout == ColumnView.LAYOUT_DICT
                    || col.isConstant() || col.getRecordFields() != null || col.hasRowErrors()
                    || col.isAuxOnlyVarchar()) {
                continue;
            }
            final long idxAddr = col.getIndexAddress();
            if (idxAddr == 0L) {
                continue;
            }
            final boolean isSparse;
            if (idxAddr == lastIdxAddr) {
                isSparse = isLastIdxSparse;
            } else {
                final int first = Unsafe.getInt(idxAddr);
                final int mid = Unsafe.getInt(idxAddr + ((long) (rowCount >>> 1) << 2));
                final int last = Unsafe.getInt(idxAddr + ((long) (rowCount - 1) << 2));
                final int minRow = Math.min(first, Math.min(mid, last));
                final int maxRow = Math.max(first, Math.max(mid, last));
                final long span = (long) maxRow - minRow + 1L;
                isSparse = span >= SPARSE_MIN_SPAN && (long) rowCount * SPARSE_INV_SELECTIVITY <= span;
                lastIdxAddr = idxAddr;
                isLastIdxSparse = isSparse;
            }
            if (!isSparse) {
                continue;
            }
            final int type = metadata.getColumnType(c);
            final short tag = ColumnType.tagOf(type);
            if (tag == ColumnType.RECORD || tag == ColumnType.CURSOR || tag == ColumnType.UNDEFINED) {
                continue;
            }
            fixedMinBytes += minColumnBytes(type, rowCount);
            if (fixedMinBytes > SPARSE_MAX_COPY_BYTES) {
                return;
            }
            dataColumns.add(c);
        }
        final int dataColCount = dataColumns.size();
        if (dataColCount == 0) {
            return;
        }
        NativeOutputs rows = null;
        try {
            rows = pool.takeOutputs(NativeOutputs.Kind.ROWS);
            final long copierHandle = copier.open(context);
            final long descAddr = descriptors.get((long) dataColCount * NativeExpressions.COLUMN_DESC_SIZE, tracker);
            for (int k = 0; k < dataColCount; k++) {
                final int colIdx = dataColumns.getQuick(k);
                view.getColumn(colIdx).describe(descAddr + (long) k * NativeExpressions.COLUMN_DESC_SIZE, metadata.getColumnType(colIdx));
            }
            if (!NativePipelines.copyBounded(copierHandle, descAddr, dataColCount, rowCount, SPARSE_MAX_COPY_BYTES, rows.getAddress())) {
                final NativeOutputs skipped = rows;
                rows = null;
                CairoException.rethrowCleanupFailure(skipped.allocation.release(null));
                return;
            }
            final long written = NativeRowBatch.writtenBytes(rows.getAddress());
            densifiedBytes += written;
            borrowedOutputs.add(rows);
            final long batchAddr = rows.getAddress();
            for (int k = 0; k < dataColCount; k++) {
                final int colIdx = dataColumns.getQuick(k);
                final ColumnView col = view.getColumn(colIdx);
                final BufferOwner symOwner = col.getSymbolOwner();
                col.ofDescriptor(NativeRowBatch.column(batchAddr, k), rows.allocation, col.getSymbolTable());
                col.setSymbolOwner(symOwner);
            }
            rows = null;
        } catch (Throwable th) {
            Throwable failure = (th instanceof CairoException e && e.isOutOfMemory()) ? null : th;
            if (rows != null) {
                try {
                    failure = rows.allocation.release(failure);
                } catch (Throwable cleanup) {
                    failure = Misc.foldCleanupFailure(failure, cleanup);
                }
            }
            CairoException.rethrowCleanupFailure(failure);
        }
    }
}
