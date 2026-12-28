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

package io.questdb.cairo.sql;

import io.questdb.cairo.CairoConfiguration;
import io.questdb.cairo.CairoException;
import io.questdb.cairo.ColumnType;
import io.questdb.cairo.ParquetMetaFileReader;
import io.questdb.griffin.engine.table.parquet.ParquetDecoder;
import io.questdb.griffin.engine.table.parquet.ParquetPartitionDecoder;
import io.questdb.griffin.engine.table.parquet.RowGroupBuffers;
import io.questdb.std.DirectIntList;
import io.questdb.std.DirectLongList;
import io.questdb.std.IntHashSet;
import io.questdb.std.IntList;
import io.questdb.std.MemoryTag;
import io.questdb.std.Misc;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Unsafe;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.TestOnly;

/**
 * Owns the Java side of one prepared partition-frame window. The native cursor
 * borrows the base views, so this object closes the cursor before releasing the
 * Parquet base backing.
 */
final class PartitionFrameWindowContext implements QuietCloseable {
    private static final int CUT_BACKWARD = 2;
    private static final int CUT_FORWARD = 1;
    private static final int CUT_NONE = 0;
    private final PartitionFrameDecoder decoder;
    private final BaseViewLease primaryBaseLease;
    private final ProjectionPlan projectionPlan;
    private long coalescedWindowCount;
    private DirectLongList combinedBaseViews;
    private boolean isRemainingBaseLoadedEagerly;
    private int lastObservedSelectivityPermille = -1;
    private DirectIntList normalizedTargetColumns;
    private BaseViewLease payloadBaseLease;
    private DirectIntList payloadColumns;
    private BaseViewLease precedingBase;
    private int preparedBaseRowHi = -1;
    private int preparedBaseRowLo = -1;
    private int preparedCutKind = CUT_NONE;
    private long preparedPlanRevision = -1;
    private long preparedTrackerAddress;
    private boolean preparedTsAligned;
    private int preparedWindow = -1;
    private long primaryBaseDecodedColumns;
    private BaseViewLease remainingBaseLease;
    private DirectIntList remainingBaseSurvivors;
    private long remainingBaseDecodeCount;
    private long remainingBaseDecodedColumns;
    private long remainingBaseDecodedRows;
    private long remainingBaseSkippedCount;
    private DirectIntList remainingMissingColumns;
    private long state;
    private DirectIntList timestampOnlyColumns;

    PartitionFrameWindowContext(CairoConfiguration configuration) {
        BaseViewLease primaryBaseLease = null;
        PartitionFrameDecoder decoder = null;
        ProjectionPlan projectionPlan = null;
        try {
            decoder = configuration.newPartitionFrameDecoder();
            if (decoder == null) {
                throw new IllegalStateException("partition frame decoder factory returned null");
            }
            primaryBaseLease = new BaseViewLease(configuration);
            projectionPlan = new ProjectionPlan();
        } catch (Throwable th) {
            Misc.free(primaryBaseLease);
            Misc.free(decoder);
            Misc.free(projectionPlan);
            throw th;
        }
        this.primaryBaseLease = primaryBaseLease;
        this.decoder = decoder;
        this.projectionPlan = projectionPlan;
    }

    @Override
    public void close() {
        releaseWindow();
        Misc.free(primaryBaseLease);
        remainingBaseLease = Misc.free(remainingBaseLease);
        remainingBaseSurvivors = Misc.free(remainingBaseSurvivors);
        remainingMissingColumns = Misc.free(remainingMissingColumns);
        payloadBaseLease = Misc.free(payloadBaseLease);
        payloadColumns = Misc.free(payloadColumns);
        normalizedTargetColumns = Misc.free(normalizedTargetColumns);
        combinedBaseViews = Misc.free(combinedBaseViews);
        precedingBase = Misc.free(precedingBase);
        timestampOnlyColumns = Misc.free(timestampOnlyColumns);
        Misc.free(decoder);
        Misc.free(projectionPlan);
        lastObservedSelectivityPermille = -1;
        state = 0;
    }

    boolean bind(long state) {
        if (this.state == state) {
            return false;
        }
        releaseWindow();
        decoder.bind(state);
        this.state = state;
        return true;
    }

    void clearPayloadBaseViews() {
        if (payloadBaseLease != null) {
            payloadBaseLease.clear();
        }
        if (combinedBaseViews != null) {
            combinedBaseViews.clear();
        }
        if (payloadColumns != null) {
            payloadColumns.clear();
        }
    }

    PartitionFrameDecoder decoder() {
        return decoder;
    }

    boolean hasExtraParquetPayloadColumns(PageFrameAddressCache addressCache, int frameIndex, DirectIntList targetColumns) {
        if (addressCache.getFrameFormat(frameIndex) != PartitionFormat.PARQUET || targetColumns.size() == 0) {
            return false;
        }
        final long frameState = addressCache.getPartitionFrameState(frameIndex);
        if (frameState == 0) {
            return false;
        }
        final int tsColumnId = addressCache.getColumnMapping().getTimestampWriterIndex();
        final int keyCount = PartitionFrameState.getDedupKeyCount(frameState);
        for (long i = 0, n = targetColumns.size(); i < n; i += 2) {
            final int colId = targetColumns.get(i);
            if (colId == tsColumnId) {
                continue;
            }
            boolean isKey = false;
            for (int k = 0; k < keyCount; k++) {
                if (PartitionFrameState.getDedupKeyColumnId(frameState, k) == colId) {
                    isKey = true;
                    break;
                }
            }
            if (!isKey) {
                return true;
            }
        }
        return false;
    }

    boolean isActive() {
        return state != 0;
    }

    boolean isWindowPrepared() {
        return preparedWindow >= 0;
    }

    @TestOnly
    long getCoalescedWindowCount() {
        return coalescedWindowCount;
    }

    @TestOnly
    long getPrimaryBaseDecodedColumns() {
        return primaryBaseDecodedColumns;
    }

    @TestOnly
    long getRemainingBaseDecodeCount() {
        return remainingBaseDecodeCount;
    }

    @TestOnly
    long getRemainingBaseDecodedColumns() {
        return remainingBaseDecodedColumns;
    }

    @TestOnly
    long getRemainingBaseDecodedRows() {
        return remainingBaseDecodedRows;
    }

    @TestOnly
    long getRemainingBaseSkippedCount() {
        return remainingBaseSkippedCount;
    }

    @TestOnly
    void resetMetrics() {
        coalescedWindowCount = 0;
        primaryBaseDecodedColumns = 0;
        remainingBaseDecodeCount = 0;
        remainingBaseDecodedColumns = 0;
        remainingBaseDecodedRows = 0;
        remainingBaseSkippedCount = 0;
    }

    /**
     * Materializes Phase 2 remaining columns for {@code survivorRowsAddress[0..survivorRowCount)}.
     * When {@link PartitionFrameDecoder#supportsLazyRemainingBase()} is true and Phase 1 deferred
     * remaining base columns, acquires {@code remainingBaseLease} lazily ONLY when
     * {@code baseSurvivorRows} is non-empty and at least one requested column is absent from
     * {@code primaryBaseLease}.
     */
    long materializeRemaining(
            PageFrameAddressCache addressCache,
            int frameIndex,
            RowGroupBuffers targetBuffers,
            int columnOffset,
            DirectIntList columns,
            int rowLo,
            int rowHi,
            long survivorRowsAddress,
            long survivorRowCount,
            boolean fillNulls
    ) {
        prepareWindow(addressCache, frameIndex, targetBuffers);
        if (isRemainingBaseLoadedEagerly || !decoder.supportsLazyRemainingBase()) {
            final long resource = decoder.materializeRemaining(
                    targetBuffers,
                    columnOffset,
                    columns,
                    rowLo,
                    rowHi,
                    survivorRowsAddress,
                    survivorRowCount,
                    fillNulls
            );
            final int observed = decoder.observedSelectivityPermille();
            if (observed >= 0) {
                lastObservedSelectivityPermille = observed;
            }
            return resource;
        }

        if (remainingMissingColumns == null) {
            remainingMissingColumns = new DirectIntList(32, MemoryTag.NATIVE_PARQUET_PARTITION_DECODER);
        }
        remainingMissingColumns.clear();
        for (long i = 0, n = columns.size(); i < n; i += 2) {
            final int colId = columns.get(i);
            final int colType = columns.get(i + 1);
            if (!primaryBaseLease.hasColumn(colId)) {
                ProjectionPlan.addRequiredColumn(remainingMissingColumns, colId, colType);
            }
        }
        ProjectionPlan.sortByColumnId(remainingMissingColumns);

        final long plan = decoder.planRemainingExtents(columns, rowLo, rowHi, survivorRowsAddress, survivorRowCount);
        try {
            final int baseSurvivorCount = decoder.getExtentPlanBaseSurvivorCount(plan);
            final long baseRows = PartitionFrameState.getBaseRowCount(state, preparedWindow);
            long remainingViewsAddress = 0;
            int remainingViewsCount = 0;
            int remainingBaseLayout = PartitionFrameDecoder.REMAINING_BASE_LAYOUT_WINDOW_INDEXED;

            if (baseSurvivorCount == 0 || baseRows == 0 || remainingMissingColumns.size() == 0) {
                remainingBaseSkippedCount++;
            } else if (addressCache.getFrameFormat(frameIndex) == PartitionFormat.PARQUET) {
                if (remainingBaseSurvivors == null) {
                    remainingBaseSurvivors = new DirectIntList(64, MemoryTag.NATIVE_PARQUET_PARTITION_DECODER);
                }
                decoder.writeExtentPlanBaseSurvivors(plan, remainingBaseSurvivors);
                if (remainingBaseLease == null) {
                    remainingBaseLease = new BaseViewLease(primaryBaseLease.configuration);
                }
                final int decodedCols = remainingBaseLease.prepareParquetFiltered(
                        addressCache,
                        frameIndex,
                        remainingMissingColumns,
                        targetBuffers,
                        state,
                        preparedWindow,
                        Math.toIntExact(baseRows),
                        remainingBaseSurvivors
                );
                if (decodedCols > 0) {
                    remainingBaseDecodeCount++;
                    remainingBaseDecodedColumns += decodedCols;
                    remainingBaseDecodedRows += remainingBaseSurvivors.size();
                } else {
                    remainingBaseSkippedCount++;
                }
                remainingViewsAddress = remainingBaseLease.viewAddress();
                remainingViewsCount = remainingBaseLease.viewCount();
                remainingBaseLayout = PartitionFrameDecoder.REMAINING_BASE_LAYOUT_COMPACT_SURVIVORS;
            } else {
                if (remainingBaseLease == null) {
                    remainingBaseLease = new BaseViewLease(primaryBaseLease.configuration);
                }
                remainingBaseLease.prepareNative(addressCache, frameIndex, remainingMissingColumns);
                remainingViewsAddress = remainingBaseLease.viewAddress();
                remainingViewsCount = remainingBaseLease.viewCount();
                remainingBaseLayout = PartitionFrameDecoder.REMAINING_BASE_LAYOUT_WINDOW_INDEXED;
                if (remainingViewsCount > 0) {
                    remainingBaseDecodeCount++;
                    remainingBaseDecodedColumns += remainingViewsCount;
                } else {
                    remainingBaseSkippedCount++;
                }
            }

            final long resource = decoder.materializeRemainingWithBase(
                    targetBuffers,
                    columnOffset,
                    columns,
                    rowLo,
                    rowHi,
                    survivorRowsAddress,
                    survivorRowCount,
                    fillNulls,
                    remainingViewsAddress,
                    remainingViewsCount,
                    remainingBaseLayout
            );
            final int observed = decoder.observedSelectivityPermille();
            if (observed >= 0) {
                lastObservedSelectivityPermille = observed;
            }
            return resource;
        } finally {
            decoder.releaseExtentPlan(plan);
            if (remainingBaseLease != null) {
                remainingBaseLease.clear();
            }
        }
    }

    DirectIntList normalizedTargetColumns() {
        return normalizedTargetColumns;
    }

    long payloadBaseViewsAddress() {
        return combinedBaseViews == null || combinedBaseViews.size() == 0 ? 0 : combinedBaseViews.getAddress();
    }

    int payloadBaseViewsCount() {
        return combinedBaseViews == null ? 0 : (int) (combinedBaseViews.size() / BaseViewLease.BASE_VIEW_LONGS);
    }

    void prepareKeysOnlyWindow(PageFrameAddressCache addressCache, int frameIndex, RowGroupBuffers targetBuffers) {
        updateProjection(null, null, addressCache.getColumnMapping(), addressCache.getColumnTypes());
        prepareWindow(addressCache, frameIndex, targetBuffers);
    }

    void preparePayloadBaseViews(
            PageFrameAddressCache addressCache,
            int frameIndex,
            DirectIntList targetColumns,
            RowGroupBuffers targetBuffers,
            int baseRowLo,
            int baseRowHi
    ) {
        clearPayloadBaseViews();
        if (normalizedTargetColumns == null) {
            normalizedTargetColumns = new DirectIntList(32, MemoryTag.NATIVE_PARQUET_PARTITION_DECODER);
        }
        normalizedTargetColumns.clear();
        for (long i = 0, n = targetColumns.size(); i < n; i += 2) {
            normalizedTargetColumns.add(targetColumns.get(i));
            normalizedTargetColumns.add(ProjectionPlan.normalizeType(targetColumns.get(i + 1)));
        }
        if (combinedBaseViews == null) {
            combinedBaseViews = new DirectLongList(64, MemoryTag.NATIVE_PARQUET_PARTITION_DECODER);
        }
        combinedBaseViews.clear();
        for (long i = 0, n = primaryBaseLease.views.size(); i < n; i++) {
            combinedBaseViews.add(primaryBaseLease.views.get(i));
        }
        if (baseRowHi > baseRowLo) {
            if (payloadColumns == null) {
                payloadColumns = new DirectIntList(32, MemoryTag.NATIVE_PARQUET_PARTITION_DECODER);
            }
            payloadColumns.clear();
            for (long i = 0, n = normalizedTargetColumns.size(); i < n; i += 2) {
                final int colId = normalizedTargetColumns.get(i);
                final int type = normalizedTargetColumns.get(i + 1);
                if (!primaryBaseLease.hasColumn(colId)) {
                    ProjectionPlan.addRequiredColumn(payloadColumns, colId, type);
                }
            }
            if (payloadColumns.size() > 0) {
                if (payloadBaseLease == null) {
                    payloadBaseLease = new BaseViewLease(primaryBaseLease.configuration);
                }
                payloadBaseLease.prepareParquetRange(
                        addressCache,
                        frameIndex,
                        payloadColumns,
                        targetBuffers,
                        state,
                        preparedWindow,
                        baseRowLo,
                        baseRowHi
                );
                for (long i = 0, n = payloadBaseLease.views.size(); i < n; i++) {
                    combinedBaseViews.add(payloadBaseLease.views.get(i));
                }
                sortBaseViewsByColumnId(combinedBaseViews);
            }
        }
    }

    void prepareWindow(PageFrameAddressCache addressCache, int frameIndex, RowGroupBuffers targetBuffers) {
        final long frameState = addressCache.getPartitionFrameState(frameIndex);
        if (frameState == 0 || frameState != state) {
            throw new IllegalStateException("partition frame window context is not bound to the frame state");
        }
        final int window = addressCache.getParquetRowGroup(frameIndex);
        final long trackerAddress = targetBuffers.memoryTrackerAddr();
        if (preparedWindow == window
                && preparedPlanRevision == projectionPlan.revision()
                && preparedTrackerAddress == trackerAddress
                && preparedCutKind == CUT_NONE) {
            return;
        }

        releaseWindow();
        try {
            final boolean hasRemaining = projectionPlan.hasRemainingColumns();
            final boolean isCoalesced = hasRemaining
                    && decoder.supportsLazyRemainingBase()
                    && lastObservedSelectivityPermille >= PartitionFrameDecoder.DEFAULT_COALESCE_SELECTIVITY_PERMILLE;
            final boolean isLazyRemaining = hasRemaining
                    && decoder.supportsLazyRemainingBase()
                    && !isCoalesced;
            if (isCoalesced) {
                coalescedWindowCount++;
            }
            final DirectIntList phase1Columns = projectionPlan.requiredColumns(frameState, window, isLazyRemaining);
            final int preparedCols = primaryBaseLease.prepare(
                    addressCache,
                    frameIndex,
                    phase1Columns,
                    targetBuffers,
                    frameState,
                    window
            );
            if (preparedCols > 0) {
                primaryBaseDecodedColumns += preparedCols;
            }
            isRemainingBaseLoadedEagerly = !isLazyRemaining;
            openAndAttachPreceding(
                    addressCache,
                    frameIndex,
                    targetBuffers,
                    frameState,
                    window,
                    trackerAddress,
                    0,
                    -1,
                    CUT_NONE,
                    0,
                    -1,
                    true
            );
        } catch (Throwable th) {
            releaseWindow();
            throw th;
        }
    }

    /**
     * Prepares a forward-cut Parquet base covering {@code [0, requestedBaseRowHi)} when
     * {@code requestedBaseRowHi <= baseRows / 2}, or falls back to the full base.
     */
    void prepareWindowForward(
            PageFrameAddressCache addressCache,
            int frameIndex,
            RowGroupBuffers targetBuffers,
            long requestedBaseRowHi
    ) {
        final long frameState = addressCache.getPartitionFrameState(frameIndex);
        if (frameState == 0 || frameState != state) {
            throw new IllegalStateException("partition frame window context is not bound to the frame state");
        }
        final int window = addressCache.getParquetRowGroup(frameIndex);
        final long baseRows = PartitionFrameState.getBaseRowCount(frameState, window);
        if (addressCache.getFrameFormat(frameIndex) != PartitionFormat.PARQUET
                || !decoder.supportsBaseCut()
                || requestedBaseRowHi <= 0
                || requestedBaseRowHi > baseRows / 2) {
            prepareWindow(addressCache, frameIndex, targetBuffers);
            return;
        }
        final int cutHi = (int) requestedBaseRowHi;
        final long trackerAddress = targetBuffers.memoryTrackerAddr();
        if (preparedWindow == window
                && preparedPlanRevision == projectionPlan.revision()
                && preparedTrackerAddress == trackerAddress
                && (preparedCutKind == CUT_NONE || (preparedCutKind == CUT_FORWARD && preparedBaseRowHi >= cutHi))) {
            return;
        }

        releaseWindow();
        try {
            final int preparedCols = primaryBaseLease.prepareParquetRange(
                    addressCache,
                    frameIndex,
                    projectionPlan.requiredColumns(frameState, window, false),
                    targetBuffers,
                    frameState,
                    window,
                    0,
                    cutHi
            );
            if (preparedCols > 0) {
                primaryBaseDecodedColumns += preparedCols;
            }
            isRemainingBaseLoadedEagerly = true;
            openAndAttachPreceding(
                    addressCache,
                    frameIndex,
                    targetBuffers,
                    frameState,
                    window,
                    trackerAddress,
                    0,
                    cutHi,
                    CUT_FORWARD,
                    0,
                    cutHi,
                    false
            );
        } catch (Throwable th) {
            releaseWindow();
            throw th;
        }
    }

    /**
     * Prepares a backward-cut Parquet base covering at least the last {@code maxRows} base
     * rows of {@code window} (aligned to a timestamp start when needed for non-key-order dedup),
     * falling back to the full base when a cut is not eligible.
     */
    void prepareWindowTrailing(
            PageFrameAddressCache addressCache,
            int frameIndex,
            RowGroupBuffers targetBuffers,
            int rowLo,
            int maxRows
    ) {
        if (!tryPrepareWindowTrailing(addressCache, frameIndex, targetBuffers, rowLo, maxRows)) {
            prepareWindow(addressCache, frameIndex, targetBuffers);
        }
    }

    void releaseWindow() {
        decoder.releaseWindow();
        primaryBaseLease.clear();
        if (remainingBaseLease != null) {
            remainingBaseLease.clear();
        }
        clearPayloadBaseViews();
        isRemainingBaseLoadedEagerly = false;
        invalidatePreparedKey();
    }

    /**
     * Tries to prepare a backward-cut Parquet base for a request ending at the window end.
     * Returns {@code true} if the window is ready (from a backward cut or already-cached full
     * window), or {@code false} if no cut is eligible (so the caller may choose two-phase or full).
     */
    boolean tryPrepareWindowTrailing(
            PageFrameAddressCache addressCache,
            int frameIndex,
            RowGroupBuffers targetBuffers,
            int rowLo,
            int maxRows
    ) {
        final long frameState = addressCache.getPartitionFrameState(frameIndex);
        if (frameState == 0 || frameState != state) {
            throw new IllegalStateException("partition frame window context is not bound to the frame state");
        }
        final int window = addressCache.getParquetRowGroup(frameIndex);
        final long baseRows = PartitionFrameState.getBaseRowCount(frameState, window);
        if (addressCache.getFrameFormat(frameIndex) != PartitionFormat.PARQUET
                || !decoder.supportsBaseCut()
                || maxRows <= 0
                || maxRows > baseRows / 2) {
            return false;
        }
        final int baseRowsInt = Math.toIntExact(baseRows);
        final int s0 = baseRowsInt - maxRows;
        final boolean isExact = PartitionFrameState.isExactRowCount(frameState, window);
        final long trackerAddress = targetBuffers.memoryTrackerAddr();
        if (preparedWindow == window
                && preparedPlanRevision == projectionPlan.revision()
                && preparedTrackerAddress == trackerAddress
                && (preparedCutKind == CUT_NONE
                || (preparedCutKind == CUT_BACKWARD && preparedBaseRowLo <= s0 && (preparedTsAligned || isExact || rowLo == 0)))) {
            return true;
        }

        final ColumnMapping mapping = addressCache.getColumnMapping();
        final DirectIntList required = projectionPlan.requiredColumns(frameState, window, false);
        final int requiredColCount = (int) (required.size() / 2);
        final int keyColCount = (int) (projectionPlan.keysOnlyColumns(frameState, mapping).size() / 2);
        // On wide dedup tables, cap one-pass backward cuts so they never decode more cells than
        // a keys-only two-phase decode over the full row group.
        final int maxCutRows = !isExact && requiredColCount > keyColCount
                ? Math.min(baseRowsInt / 2, (int) (((long) baseRowsInt * keyColCount) / requiredColCount))
                : baseRowsInt / 2;
        if (maxRows > maxCutRows) {
            return false;
        }

        releaseWindow();
        try {
            final long dedupSortVersion = primaryBaseLease.getParquetDedupSortVersion(addressCache, frameIndex, window);
            final boolean needsExactTsStart = !isExact && (rowLo > 0 || !decoder.isKeyOrderedWindow(window, dedupSortVersion));
            if (!needsExactTsStart) {
                final int preparedCols = primaryBaseLease.prepareParquetRange(
                        addressCache, frameIndex, required, targetBuffers, frameState, window, s0, baseRowsInt
                );
                if (preparedCols > 0) {
                    primaryBaseDecodedColumns += preparedCols;
                }
                isRemainingBaseLoadedEagerly = true;
                openAndAttachPreceding(
                        addressCache, frameIndex, targetBuffers, frameState, window, trackerAddress,
                        s0, -1, CUT_BACKWARD, s0, baseRowsInt, false
                );
                return true;
            }

            // Non-key-order dedup (or rowLo > 0): verify S is the first base row of its timestamp.
            // Decode [s0 - 1, baseRows) in one pass; if ts[s0 - 1] < ts[s0], the cut is already exact.
            final int initialPreparedCols = primaryBaseLease.prepareParquetRange(
                    addressCache, frameIndex, required, targetBuffers, frameState, window, s0 - 1, baseRowsInt
            );
            final int tsColId = mapping.getTimestampWriterIndex();
            final long tsAddr = primaryBaseLease.getDataAddress(tsColId);
            if (tsAddr == 0) {
                releaseWindow();
                return false;
            }
            final long tsBefore = Unsafe.getLong(tsAddr);
            final long tsAtS0 = Unsafe.getLong(tsAddr + Long.BYTES);
            if (tsBefore < tsAtS0) {
                if (initialPreparedCols > 0) {
                    primaryBaseDecodedColumns += initialPreparedCols;
                }
                isRemainingBaseLoadedEagerly = true;
                openAndAttachPreceding(
                        addressCache, frameIndex, targetBuffers, frameState, window, trackerAddress,
                        s0, -1, CUT_BACKWARD, s0, baseRowsInt, true
                );
                return true;
            }

            // Tie group crosses s0: probe only the timestamp column backward, doubling step size.
            if (timestampOnlyColumns == null) {
                timestampOnlyColumns = new DirectIntList(4, MemoryTag.NATIVE_PARQUET_PARTITION_DECODER);
            }
            timestampOnlyColumns.clear();
            timestampOnlyColumns.add(tsColId);
            timestampOnlyColumns.add(ProjectionPlan.normalizeType(mapping.getTimestampType()));

            final int minAllowedS = Math.max(1, baseRowsInt - maxCutRows);
            int curHi = s0 - 1;
            int step = Math.max(maxRows, 64);
            int exactS = -1;
            while (curHi >= minAllowedS) {
                final int probeLo = Math.max(minAllowedS - 1, curHi - step);
                primaryBaseLease.clear();
                primaryBaseLease.prepareParquetRange(
                        addressCache, frameIndex, timestampOnlyColumns, targetBuffers,
                        frameState, window, probeLo, curHi
                );
                final long probeAddr = primaryBaseLease.getDataAddress(tsColId);
                if (probeAddr == 0) {
                    break;
                }
                final int count = curHi - probeLo;
                if (Unsafe.getLong(probeAddr) < tsAtS0) {
                    int lo = 0;
                    int hi = count;
                    while (lo < hi) {
                        final int mid = (lo + hi) >>> 1;
                        if (Unsafe.getLong(probeAddr + (long) mid * Long.BYTES) < tsAtS0) {
                            lo = mid + 1;
                        } else {
                            hi = mid;
                        }
                    }
                    exactS = probeLo + lo;
                    break;
                }
                if (probeLo == minAllowedS - 1) {
                    break;
                }
                curHi = probeLo;
                step = step <= (baseRowsInt >>> 1) ? step << 1 : baseRowsInt;
            }
            primaryBaseLease.clear();
            if (exactS < minAllowedS) {
                return false;
            }
            final int preparedCols = primaryBaseLease.prepareParquetRange(
                    addressCache, frameIndex, required, targetBuffers, frameState, window, exactS, baseRowsInt
            );
            if (preparedCols > 0) {
                primaryBaseDecodedColumns += preparedCols;
            }
            isRemainingBaseLoadedEagerly = true;
            openAndAttachPreceding(
                    addressCache, frameIndex, targetBuffers, frameState, window, trackerAddress,
                    exactS, -1, CUT_BACKWARD, exactS, baseRowsInt, true
            );
            return true;
        } catch (Throwable th) {
            releaseWindow();
            throw th;
        }
    }

    void unbind() {
        if (state != 0) {
            releaseWindow();
            lastObservedSelectivityPermille = -1;
            state = 0;
        }
    }

    void updateProjection(
            @Nullable DirectIntList primaryPairs,
            @Nullable IntHashSet primaryColumnIndexes,
            ColumnMapping columnMapping,
            IntList columnTypes
    ) {
        if (projectionPlan.prepareCandidate(primaryPairs, primaryColumnIndexes, columnMapping, columnTypes)) {
            releaseWindow();
            lastObservedSelectivityPermille = -1;
            projectionPlan.commitCandidate(columnMapping);
        }
    }

    private static void sortBaseViewsByColumnId(DirectLongList views) {
        final int stride = BaseViewLease.BASE_VIEW_LONGS;
        final long count = views.size() / stride;
        for (long i = 1; i < count; i++) {
            final long key = views.get(i * stride);
            long j = i - 1;
            if (views.get(j * stride) <= key) {
                continue;
            }
            final long c1 = views.get(i * stride + 1);
            final long c2 = views.get(i * stride + 2);
            final long c3 = views.get(i * stride + 3);
            final long c4 = views.get(i * stride + 4);
            final long c5 = views.get(i * stride + 5);
            final long c6 = views.get(i * stride + 6);
            while (j >= 0 && views.get(j * stride) > key) {
                final long src = j * stride;
                final long dst = (j + 1) * stride;
                for (int k = 0; k < stride; k++) {
                    views.set(dst + k, views.get(src + k));
                }
                j--;
            }
            final long dst = (j + 1) * stride;
            views.set(dst, key);
            views.set(dst + 1, c1);
            views.set(dst + 2, c2);
            views.set(dst + 3, c3);
            views.set(dst + 4, c4);
            views.set(dst + 5, c5);
            views.set(dst + 6, c6);
        }
    }

    private void invalidatePreparedKey() {
        preparedBaseRowHi = -1;
        preparedBaseRowLo = -1;
        preparedCutKind = CUT_NONE;
        preparedPlanRevision = -1;
        preparedTrackerAddress = 0;
        preparedTsAligned = false;
        preparedWindow = -1;
    }

    private void openAndAttachPreceding(
            PageFrameAddressCache addressCache,
            int frameIndex,
            RowGroupBuffers targetBuffers,
            long frameState,
            int window,
            long trackerAddress,
            int baseRowLo,
            int baseRowHi,
            int cutKind,
            int cachedLo,
            int cachedHi,
            boolean tsAligned
    ) {
        decoder.prepareWindow(
                window,
                projectionPlan.pairs(),
                projectionPlan.primaryColumnCount(),
                primaryBaseLease.viewAddress(),
                primaryBaseLease.viewCount(),
                primaryBaseLease.dedupSortVersion,
                trackerAddress,
                baseRowLo,
                baseRowHi
        );
        for (int previous; (previous = decoder.requiredBaseWindow()) >= 0; ) {
            if (precedingBase == null) {
                precedingBase = new BaseViewLease(primaryBaseLease.configuration);
            }
            try {
                precedingBase.prepare(
                        addressCache,
                        frameIndex,
                        projectionPlan.keysOnlyColumns(frameState, addressCache.getColumnMapping()),
                        targetBuffers,
                        frameState,
                        previous
                );
                decoder.addBaseWindow(previous, precedingBase.viewAddress(), precedingBase.viewCount());
            } finally {
                precedingBase.clear();
            }
        }
        preparedBaseRowHi = cachedHi;
        preparedBaseRowLo = cachedLo;
        preparedCutKind = cutKind;
        preparedPlanRevision = projectionPlan.revision();
        preparedTrackerAddress = trackerAddress;
        preparedTsAligned = tsAligned;
        preparedWindow = window;
    }

    private static final class BaseViewLease implements QuietCloseable {
        private static final int BASE_VIEW_LONGS = 7;
        private final CairoConfiguration configuration;
        private final RowGroupBuffers parquetBuffers;
        private final DirectIntList parquetColumns;
        private final DirectLongList views;
        private @Nullable DirectLongList filteredRowLongs;
        // The dedup version whose keys order the prepared base rows within each timestamp. A parquet row
        // group records it in _pm; the partition frame state claims the order of a native base itself.
        private long dedupSortVersion = ParquetMetaFileReader.DEDUP_SORT_VERSION_UNSET;
        private ParquetPartitionDecoder parquetDecoder;
        private long parquetResource;

        private BaseViewLease(CairoConfiguration configuration) {
            this.configuration = configuration;
            RowGroupBuffers parquetBuffers = null;
            DirectIntList parquetColumns = null;
            DirectLongList views = null;
            try {
                parquetBuffers = new RowGroupBuffers(MemoryTag.NATIVE_PARQUET_PARTITION_DECODER, true);
                parquetColumns = new DirectIntList(32, MemoryTag.NATIVE_PARQUET_PARTITION_DECODER);
                views = new DirectLongList(64, MemoryTag.NATIVE_PARQUET_PARTITION_DECODER);
            } catch (Throwable th) {
                Misc.free(parquetBuffers);
                Misc.free(parquetColumns);
                Misc.free(views);
                throw th;
            }
            this.parquetBuffers = parquetBuffers;
            this.parquetColumns = parquetColumns;
            this.views = views;
        }

        @Override
        public void close() {
            clear();
            Misc.free(parquetBuffers);
            Misc.free(parquetColumns);
            filteredRowLongs = Misc.free(filteredRowLongs);
            parquetDecoder = Misc.free(parquetDecoder);
            Misc.free(views);
        }

        // A required column the query does not select is a dedup key of an inexact window;
        // the frame carries its pages next to the designated timestamp. Anything else would
        // silently decode as nulls, so it fails loud.
        private void addDedupKeyView(PageFrameAddressCache addressCache, int frameIndex, int columnId, int type) {
            for (int key = 0, n = addressCache.getDedupKeyPageCount(frameIndex); key < n; key++) {
                if (addressCache.getDedupKeyPage(frameIndex, key, PageFrame.DEDUP_KEY_PAGE_COLUMN_ID) == columnId) {
                    final long dataAddr = addressCache.getDedupKeyPage(frameIndex, key, PageFrame.DEDUP_KEY_PAGE_DATA_ADDRESS);
                    final long auxAddr = addressCache.getDedupKeyPage(frameIndex, key, PageFrame.DEDUP_KEY_PAGE_AUX_ADDRESS);
                    if (dataAddr != 0 || auxAddr != 0) {
                        addView(
                                columnId,
                                type,
                                dataAddr,
                                addressCache.getDedupKeyPage(frameIndex, key, PageFrame.DEDUP_KEY_PAGE_DATA_SIZE),
                                auxAddr,
                                addressCache.getDedupKeyPage(frameIndex, key, PageFrame.DEDUP_KEY_PAGE_AUX_SIZE),
                                addressCache.getDedupKeyPage(frameIndex, key, PageFrame.DEDUP_KEY_PAGE_TOP)
                        );
                    }
                    return;
                }
            }
            throw CairoException.critical(0)
                    .put("native base column is not available to the partition frame decoder [columnId=").put(columnId)
                    .put(", frameIndex=").put(frameIndex)
                    .put(']');
        }

        private void addView(
                int columnId,
                int type,
                long dataAddress,
                long dataSize,
                long auxAddress,
                long auxSize,
                long top
        ) {
            views.add(columnId);
            views.add(type);
            views.add(dataAddress);
            views.add(dataSize);
            views.add(auxAddress);
            views.add(auxSize);
            views.add(top);
        }

        private void clear() {
            parquetBuffers.close();
            parquetBuffers.setMemoryTracker(null);
            if (parquetResource != 0 && parquetDecoder != null) {
                parquetDecoder.releaseDecodeResource(parquetResource);
            }
            parquetResource = 0;
            parquetColumns.clear();
            views.clear();
            dedupSortVersion = ParquetMetaFileReader.DEDUP_SORT_VERSION_UNSET;
        }

        private static int findParquetColumn(ParquetDecoder decoder, int columnId) {
            for (int column = 0, n = decoder.getColumnCount(); column < n; column++) {
                if (decoder.getColumnId(column) == columnId) {
                    return column;
                }
            }
            return -1;
        }

        private long getDataAddress(int columnId) {
            for (long i = 0, n = views.size(); i < n; i += BASE_VIEW_LONGS) {
                if (views.get(i) == columnId) {
                    return views.get(i + 2);
                }
            }
            return 0;
        }

        private long getParquetDedupSortVersion(PageFrameAddressCache addressCache, int frameIndex, int window) {
            final ParquetDecoder frameDecoder = addressCache.getParquetDecoder(frameIndex);
            if (!(frameDecoder instanceof ParquetPartitionDecoder parquetFrame)) {
                throw new IllegalStateException("materialized parquet frame has no partition decoder");
            }
            if (parquetDecoder == null) {
                parquetDecoder = configuration.newParquetPartitionDecoder();
                if (parquetDecoder == null) {
                    throw new IllegalStateException("parquet partition decoder factory returned null");
                }
            }
            if (!parquetDecoder.isSamePageFrameBinding(parquetFrame)) {
                parquetDecoder.of(parquetFrame);
            }
            return parquetDecoder.metadata().getRowGroupDedupSortVersion(window);
        }

        private boolean hasColumn(int columnId) {
            for (long i = 0, n = views.size(); i < n; i += BASE_VIEW_LONGS) {
                if (views.get(i) == columnId) {
                    return true;
                }
            }
            return false;
        }

        private int prepare(
                PageFrameAddressCache addressCache,
                int frameIndex,
                DirectIntList requiredColumns,
                RowGroupBuffers targetBuffers,
                long state,
                int window
        ) {
            if (addressCache.getFrameFormat(frameIndex) == PartitionFormat.NATIVE) {
                prepareNative(addressCache, frameIndex, requiredColumns);
                return viewCount();
            }
            return prepareParquet(addressCache, frameIndex, requiredColumns, targetBuffers, state, window);
        }

        private void prepareNative(PageFrameAddressCache addressCache, int frameIndex, DirectIntList requiredColumns) {
            final ColumnMapping mapping = addressCache.getColumnMapping();
            final int columnOffset = addressCache.toColumnOffset(frameIndex);
            for (long i = 0, n = requiredColumns.size(); i < n; i += 2) {
                final int columnId = requiredColumns.get(i);
                final int type = requiredColumns.get(i + 1);
                if (columnId == mapping.getTimestampWriterIndex()) {
                    addView(
                            columnId,
                            type,
                            addressCache.getDesignatedTimestampPageAddress(frameIndex),
                            addressCache.getDesignatedTimestampPageSize(frameIndex),
                            0,
                            0,
                            addressCache.getDesignatedTimestampPageTop(frameIndex)
                    );
                    continue;
                }
                int queryColumn = -1;
                for (int q = 0, columnCount = mapping.getColumnCount(); q < columnCount; q++) {
                    if (mapping.getOriginalWriterIndex(q) == columnId) {
                        queryColumn = q;
                        break;
                    }
                }
                if (queryColumn >= 0) {
                    final long dataAddr = addressCache.getPageAddresses().get(columnOffset + queryColumn);
                    final long auxAddr = addressCache.getAuxPageAddresses().get(columnOffset + queryColumn);
                    if (dataAddr != 0 || auxAddr != 0) {
                        addView(
                                columnId,
                                type,
                                dataAddr,
                                addressCache.getPageSizes().get(columnOffset + queryColumn),
                                auxAddr,
                                addressCache.getAuxPageSizes().get(columnOffset + queryColumn),
                                addressCache.getPageTops().get(columnOffset + queryColumn)
                        );
                    }
                } else {
                    addDedupKeyView(addressCache, frameIndex, columnId, type);
                }
            }
        }

        private int prepareParquet(
                PageFrameAddressCache addressCache,
                int frameIndex,
                DirectIntList requiredColumns,
                RowGroupBuffers targetBuffers,
                long state,
                int window
        ) {
            final long baseRows = PartitionFrameState.getBaseRowCount(state, window);
            if (baseRows == 0) {
                return 0;
            }
            return prepareParquetRange(
                    addressCache,
                    frameIndex,
                    requiredColumns,
                    targetBuffers,
                    state,
                    window,
                    0,
                    Math.toIntExact(baseRows)
            );
        }

        private int prepareParquetFiltered(
                PageFrameAddressCache addressCache,
                int frameIndex,
                DirectIntList requiredColumns,
                RowGroupBuffers targetBuffers,
                long state,
                int window,
                int baseRows,
                DirectIntList baseSurvivorRows
        ) {
            clear();
            final ParquetDecoder frameDecoder = addressCache.getParquetDecoder(frameIndex);
            if (!(frameDecoder instanceof ParquetPartitionDecoder parquetFrame)) {
                throw new IllegalStateException("materialized parquet frame has no partition decoder");
            }
            if (parquetDecoder == null) {
                parquetDecoder = configuration.newParquetPartitionDecoder();
                if (parquetDecoder == null) {
                    throw new IllegalStateException("parquet partition decoder factory returned null");
                }
            }
            if (!parquetDecoder.isSamePageFrameBinding(parquetFrame)) {
                parquetDecoder.of(parquetFrame);
            }
            if (baseRows <= 0 || baseSurvivorRows.size() == 0) {
                return 0;
            }
            for (long i = 0, n = requiredColumns.size(); i < n; i += 2) {
                final int columnId = requiredColumns.get(i);
                final int parquetColumn = findParquetColumn(parquetDecoder, columnId);
                if (parquetColumn >= 0) {
                    parquetColumns.add(parquetColumn);
                    parquetColumns.add(requiredColumns.get(i + 1));
                }
            }
            final int count = (int) (parquetColumns.size() / 2);
            if (count == 0) {
                return 0;
            }
            final long survivorCount = baseSurvivorRows.size();
            if (filteredRowLongs == null) {
                filteredRowLongs = new DirectLongList(Math.max(64L, survivorCount), MemoryTag.NATIVE_PARQUET_PARTITION_DECODER);
            }
            filteredRowLongs.clear();
            filteredRowLongs.ensureCapacity(survivorCount);
            long prev = -1;
            for (long i = 0; i < survivorCount; i++) {
                final long row = Integer.toUnsignedLong(baseSurvivorRows.get(i));
                if (row >= baseRows || row <= prev) {
                    throw CairoException.critical(0)
                            .put("base survivor row index out of range or unsorted [row=").put(row)
                            .put(", prev=").put(prev)
                            .put(", baseRows=").put(baseRows).put(']');
                }
                filteredRowLongs.add(row);
                prev = row;
            }
            parquetBuffers.copyMemoryTrackerFrom(targetBuffers);
            parquetBuffers.reopen();
            try {
                parquetDecoder.decodeRowGroupWithRowFilter(
                        parquetBuffers,
                        0,
                        parquetColumns,
                        window,
                        0,
                        baseRows,
                        filteredRowLongs.getAddress(),
                        survivorCount
                );
                parquetResource = parquetDecoder.takeDecodeResource();
            } catch (Throwable th) {
                final long resource = parquetDecoder.takeDecodeResource();
                parquetBuffers.close();
                parquetDecoder.releaseDecodeResource(resource);
                throw th;
            }
            for (int slot = 0; slot < count; slot++) {
                final int columnId = parquetDecoder.getColumnId(parquetColumns.get(2L * slot));
                final int type = parquetColumns.get(2L * slot + 1);
                final long dataSize = parquetBuffers.getChunkDataSize(slot);
                final long auxSize = parquetBuffers.getChunkAuxSize(slot);
                if (dataSize != 0 || auxSize != 0) {
                    addView(
                            columnId,
                            type,
                            parquetBuffers.getChunkDataPtr(slot),
                            dataSize,
                            parquetBuffers.getChunkAuxPtr(slot),
                            auxSize,
                            0
                    );
                }
            }
            return count;
        }

        private int prepareParquetRange(
                PageFrameAddressCache addressCache,
                int frameIndex,
                DirectIntList requiredColumns,
                RowGroupBuffers targetBuffers,
                long state,
                int window,
                int rowLo,
                int rowHi
        ) {
            final ParquetDecoder frameDecoder = addressCache.getParquetDecoder(frameIndex);
            if (!(frameDecoder instanceof ParquetPartitionDecoder parquetFrame)) {
                throw new IllegalStateException("materialized parquet frame has no partition decoder");
            }
            if (parquetDecoder == null) {
                parquetDecoder = configuration.newParquetPartitionDecoder();
                if (parquetDecoder == null) {
                    throw new IllegalStateException("parquet partition decoder factory returned null");
                }
            }
            if (!parquetDecoder.isSamePageFrameBinding(parquetFrame)) {
                parquetDecoder.of(parquetFrame);
            }

            final long baseRows = PartitionFrameState.getBaseRowCount(state, window);
            if (baseRows == 0 || rowLo >= rowHi) {
                return 0;
            }
            // A parquet window is one row group of the base.
            dedupSortVersion = parquetDecoder.metadata().getRowGroupDedupSortVersion(window);
            for (long i = 0, n = requiredColumns.size(); i < n; i += 2) {
                final int columnId = requiredColumns.get(i);
                final int parquetColumn = findParquetColumn(parquetDecoder, columnId);
                if (parquetColumn >= 0) {
                    parquetColumns.add(parquetColumn);
                    parquetColumns.add(requiredColumns.get(i + 1));
                }
            }

            final int count = (int) (parquetColumns.size() / 2);
            if (count == 0) {
                return 0;
            }
            parquetBuffers.copyMemoryTrackerFrom(targetBuffers);
            parquetBuffers.reopen();
            try {
                parquetDecoder.decodeRowGroup(
                        parquetBuffers,
                        parquetColumns,
                        window,
                        rowLo,
                        rowHi
                );
                parquetResource = parquetDecoder.takeDecodeResource();
            } catch (Throwable th) {
                final long resource = parquetDecoder.takeDecodeResource();
                parquetBuffers.close();
                parquetDecoder.releaseDecodeResource(resource);
                throw th;
            }
            for (int slot = 0; slot < count; slot++) {
                final int columnId = parquetDecoder.getColumnId(parquetColumns.get(2L * slot));
                final int type = parquetColumns.get(2L * slot + 1);
                final long dataSize = parquetBuffers.getChunkDataSize(slot);
                final long auxSize = parquetBuffers.getChunkAuxSize(slot);
                if (dataSize != 0 || auxSize != 0 || columnId == addressCache.getColumnMapping().getTimestampWriterIndex()) {
                    addView(
                            columnId,
                            type,
                            parquetBuffers.getChunkDataPtr(slot),
                            dataSize,
                            parquetBuffers.getChunkAuxPtr(slot),
                            auxSize,
                            rowLo
                    );
                }
            }
            return count;
        }

        private long viewAddress() {
            return views.size() == 0 ? 0 : views.getAddress();
        }

        private int viewCount() {
            return (int) (views.size() / BASE_VIEW_LONGS);
        }
    }

    private static final class ProjectionPlan implements QuietCloseable {
        private final DirectIntList candidatePairs;
        // Timestamp plus all dedup keys, rebuilt on demand for preceding base windows.
        private final DirectIntList keysOnlyRequiredColumns;
        private final DirectIntList pairs;
        // Primary projection columns plus timestamp (Phase 1 lazy base set).
        private final DirectIntList primaryRequiredColumns;
        private final DirectIntList requiredColumns;
        // Required columns plus the dedup keys of an inexact window, rebuilt per prepared window.
        private final DirectIntList windowRequiredColumns;
        private int candidatePrimaryColumnCount;
        private int primaryColumnCount = -1;
        private long revision;

        private ProjectionPlan() {
            DirectIntList candidatePairs = null;
            DirectIntList keysOnlyRequiredColumns = null;
            DirectIntList pairs = null;
            DirectIntList primaryRequiredColumns = null;
            DirectIntList requiredColumns = null;
            DirectIntList windowRequiredColumns = null;
            try {
                candidatePairs = new DirectIntList(32, MemoryTag.NATIVE_PARQUET_PARTITION_DECODER);
                keysOnlyRequiredColumns = new DirectIntList(16, MemoryTag.NATIVE_PARQUET_PARTITION_DECODER);
                pairs = new DirectIntList(32, MemoryTag.NATIVE_PARQUET_PARTITION_DECODER);
                primaryRequiredColumns = new DirectIntList(32, MemoryTag.NATIVE_PARQUET_PARTITION_DECODER);
                requiredColumns = new DirectIntList(32, MemoryTag.NATIVE_PARQUET_PARTITION_DECODER);
                windowRequiredColumns = new DirectIntList(32, MemoryTag.NATIVE_PARQUET_PARTITION_DECODER);
            } catch (Throwable th) {
                Misc.free(candidatePairs);
                Misc.free(keysOnlyRequiredColumns);
                Misc.free(pairs);
                Misc.free(primaryRequiredColumns);
                Misc.free(requiredColumns);
                Misc.free(windowRequiredColumns);
                throw th;
            }
            this.candidatePairs = candidatePairs;
            this.keysOnlyRequiredColumns = keysOnlyRequiredColumns;
            this.pairs = pairs;
            this.primaryRequiredColumns = primaryRequiredColumns;
            this.requiredColumns = requiredColumns;
            this.windowRequiredColumns = windowRequiredColumns;
        }

        @Override
        public void close() {
            Misc.free(candidatePairs);
            Misc.free(keysOnlyRequiredColumns);
            Misc.free(pairs);
            Misc.free(primaryRequiredColumns);
            Misc.free(requiredColumns);
            Misc.free(windowRequiredColumns);
        }

        private static void addRequiredColumn(DirectIntList columns, int columnId, int type) {
            if (columnId < 0 || type <= 0) {
                return;
            }
            final int normalizedType = normalizeType(type);
            for (long i = 0, n = columns.size(); i < n; i += 2) {
                if (columns.get(i) == columnId) {
                    return;
                }
            }
            columns.add(columnId);
            columns.add(normalizedType);
        }

        private void buildRequiredColumns(ColumnMapping columnMapping) {
            primaryRequiredColumns.clear();
            requiredColumns.clear();
            final long primaryLimit = 2L * Math.max(0, primaryColumnCount);
            for (long i = 0, n = pairs.size(); i < n; i += 2) {
                final int colId = pairs.get(i);
                final int colType = pairs.get(i + 1);
                addRequiredColumn(requiredColumns, colId, colType);
                if (i < primaryLimit) {
                    addRequiredColumn(primaryRequiredColumns, colId, colType);
                }
            }
            addRequiredColumn(
                    primaryRequiredColumns,
                    columnMapping.getTimestampWriterIndex(),
                    columnMapping.getTimestampType()
            );
            addRequiredColumn(
                    requiredColumns,
                    columnMapping.getTimestampWriterIndex(),
                    columnMapping.getTimestampType()
            );
            sortByColumnId(primaryRequiredColumns);
            sortByColumnId(requiredColumns);
        }

        private boolean hasRemainingColumns() {
            return primaryColumnCount >= 0 && (int) (pairs.size() / 2) > primaryColumnCount;
        }

        private void commitCandidate(ColumnMapping columnMapping) {
            pairs.clear();
            pairs.addAll(candidatePairs);
            primaryColumnCount = candidatePrimaryColumnCount;
            buildRequiredColumns(columnMapping);
            revision++;
        }

        private boolean isCandidateCurrent() {
            if (candidatePrimaryColumnCount != primaryColumnCount || candidatePairs.size() != pairs.size()) {
                return false;
            }
            for (long i = 0, n = pairs.size(); i < n; i++) {
                if (candidatePairs.get(i) != pairs.get(i)) {
                    return false;
                }
            }
            return true;
        }

        /**
         * Only the designated timestamp and dedup keys, used when loading keys from a
         * preceding base window that shares a timestamp with the current window.
         */
        private DirectIntList keysOnlyColumns(long state, ColumnMapping columnMapping) {
            keysOnlyRequiredColumns.clear();
            addRequiredColumn(
                    keysOnlyRequiredColumns,
                    columnMapping.getTimestampWriterIndex(),
                    columnMapping.getTimestampType()
            );
            final int keyCount = PartitionFrameState.getDedupKeyCount(state);
            for (int i = 0; i < keyCount; i++) {
                addRequiredColumn(
                        keysOnlyRequiredColumns,
                        PartitionFrameState.getDedupKeyColumnId(state, i),
                        PartitionFrameState.getDedupKeyType(state, i)
                );
            }
            sortByColumnId(keysOnlyRequiredColumns);
            return keysOnlyRequiredColumns;
        }

        private static int normalizeType(int type) {
            return ColumnType.tagOf(type) == ColumnType.VARCHAR_SLICE ? ColumnType.VARCHAR : type;
        }

        private DirectIntList pairs() {
            return pairs;
        }

        private boolean prepareCandidate(
                @Nullable DirectIntList primaryPairs,
                @Nullable IntHashSet primaryColumnIndexes,
                ColumnMapping columnMapping,
                IntList columnTypes
        ) {
            candidatePairs.clear();
            if (primaryPairs != null) {
                for (long i = 0, n = primaryPairs.size(); i < n; i += 2) {
                    candidatePairs.add(primaryPairs.get(i));
                    candidatePairs.add(normalizeType(primaryPairs.get(i + 1)));
                }
            }
            candidatePrimaryColumnCount = (int) (candidatePairs.size() / 2);
            if (primaryColumnIndexes != null) {
                final long remainingStart = candidatePairs.size();
                for (int i = 0, n = columnMapping.getColumnCount(); i < n; i++) {
                    if (primaryColumnIndexes.contains(i)) {
                        continue;
                    }
                    final int columnId = columnMapping.getOriginalWriterIndex(i);
                    boolean isPresent = false;
                    for (long p = remainingStart, m = candidatePairs.size(); p < m; p += 2) {
                        if (candidatePairs.get(p) == columnId) {
                            isPresent = true;
                            break;
                        }
                    }
                    if (!isPresent) {
                        candidatePairs.add(columnId);
                        candidatePairs.add(normalizeType(columnTypes.getQuick(i)));
                    }
                }
            }
            return !isCandidateCurrent();
        }

        private int primaryColumnCount() {
            return primaryColumnCount;
        }

        /**
         * The base columns the decoder needs for {@code window}: the primary or full projection
         * plus the timestamp, and for a window whose row count is inexact also every dedup key,
         * since duplicate resolution compares keys of rows the query may not select.
         */
        private DirectIntList requiredColumns(long state, int window, boolean isPrimaryOnly) {
            final DirectIntList base = isPrimaryOnly ? primaryRequiredColumns : requiredColumns;
            final int keyCount = PartitionFrameState.getDedupKeyCount(state);
            if (keyCount == 0 || PartitionFrameState.isExactRowCount(state, window)) {
                return base;
            }
            windowRequiredColumns.clear();
            windowRequiredColumns.addAll(base);
            for (int i = 0; i < keyCount; i++) {
                addRequiredColumn(
                        windowRequiredColumns,
                        PartitionFrameState.getDedupKeyColumnId(state, i),
                        PartitionFrameState.getDedupKeyType(state, i)
                );
            }
            sortByColumnId(windowRequiredColumns);
            return windowRequiredColumns;
        }

        private long revision() {
            return revision;
        }

        // Base views must be listed in strictly increasing column ID order.
        private static void sortByColumnId(DirectIntList columns) {
            for (long i = 2, n = columns.size(); i < n; i += 2) {
                final int columnId = columns.get(i);
                final int type = columns.get(i + 1);
                long j = i - 2;
                while (j >= 0 && columns.get(j) > columnId) {
                    columns.set(j + 2, columns.get(j));
                    columns.set(j + 3, columns.get(j + 1));
                    j -= 2;
                }
                columns.set(j + 2, columnId);
                columns.set(j + 3, type);
            }
        }
    }
}
