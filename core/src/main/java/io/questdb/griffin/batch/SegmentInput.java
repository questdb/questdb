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

import io.questdb.griffin.batch.agg.FirstObservation;
import io.questdb.griffin.batch.join.RuntimeFilter;
import io.questdb.griffin.batch.scan.MorselScan;
import io.questdb.griffin.batch.scan.ScanInput;
import io.questdb.cairo.sql.RecordCursorFactory;
import io.questdb.griffin.SqlException;
import io.questdb.std.Numbers;
import io.questdb.std.QuietCloseable;
import org.jetbrains.annotations.Nullable;

/**
 * What the drivers of a {@link DriverSegment} read, which the segment owns: a scan of a table, whose morsels the drivers
 * claim, see {@link ScanInput}, the batches of one serial input, which lanes claim in turn, see {@link FanOutInput}, the
 * groups that the drivers of another segment aggregated, see {@code HashGroupsInput}, rows that other consumers read too, see
 * {@link SharedInput}, the rows of the branches of a UNION ALL, see {@link UnionInput}, or the rows that an execution
 * chooses of two, see {@link EitherInput}.
 * The input opens and releases with each execution of the segment and creates the source of each driver once. The drivers
 * read an input in phases, one after another, see {@link SegmentRows}: a UNION ALL has those of its branches, any other
 * input has one.
 */
public interface SegmentInput extends QuietCloseable {
    // the morsels of a small table whose cuts do not depend on the driver count
    int FIXED_MORSEL_COUNT = 64;
    // the fewest rows of a morsel cut for a small table so tiny tables stay on one driver
    int MIN_MORSEL_ROWS = 8 * BatchRuntime.BATCH_ROW_COUNT;
    // floor for costly per-row operators (such as HORIZON or WINDOW JOIN) so tiny tables stay on one driver
    int MIN_COSTLY_MORSEL_ROWS = 64;
    // the morsels a driver gets of a small table so none holds up the others
    int MORSELS_PER_DRIVER = 4;

    /**
     * Sizes the morsels of {@code rows} rows for {@code driverCount} drivers up to {@code morselRows}, keeping at least
     * {@link #MIN_MORSEL_ROWS} per morsel so tiny tables stay on one driver. Cuts for {@code hasFixedMorsels} do not depend
     * on {@code driverCount}.
     */
    static int morselRows(long rows, int morselRows, int driverCount, boolean hasFixedMorsels) {
        return morselRows(rows, morselRows, driverCount, hasFixedMorsels, 1);
    }

    /**
     * Sizes the morsels of {@code rows} rows for {@code driverCount} drivers up to {@code morselRows}, scaling down
     * {@link #MIN_MORSEL_ROWS} by {@code workFactor} (clamped at {@link #MIN_COSTLY_MORSEL_ROWS}) when an operator
     * amplifies per-row work (e.g. HORIZON or WINDOW JOIN).
     */
    static int morselRows(long rows, int morselRows, int driverCount, boolean hasFixedMorsels, int workFactor) {
        if (rows < 0 || (!hasFixedMorsels && driverCount <= 1)) {
            return morselRows;
        }
        final int minFloor = workFactor > 1
                ? Math.max(MIN_COSTLY_MORSEL_ROWS, MIN_MORSEL_ROWS / workFactor)
                : MIN_MORSEL_ROWS;
        final int minRows = Math.min(minFloor, morselRows);
        final long parts = hasFixedMorsels ? FIXED_MORSEL_COUNT : (long) MORSELS_PER_DRIVER * driverCount;
        if (workFactor > 1 && minRows < BatchRuntime.BATCH_ROW_COUNT) {
            final long target = Numbers.ceilDiv(rows, parts);
            if (target <= BatchRuntime.BATCH_ROW_COUNT) {
                return (int) Math.clamp(target, minRows, morselRows);
            }
        }
        return BatchRuntime.toBatches(rows / parts, minRows, morselRows);
    }

    /**
     * Applies published dynamic runtime filters to this input before drivers start reading phase 0.
     * Returns {@code false} if an empty filter or empty partition intersection proves phase 0 has 0 rows.
     */
    default boolean applyRuntimeFilters() {
        return true;
    }

    /**
     * Opens the input for an execution, as steps of {@code open}, before the segment opens its drivers.
     */
    void beginOpen(BatchOpen open) throws SqlException;

    /**
     * Whether any dynamic runtime filters are attached inside this input.
     */
    default boolean hasRuntimeFilters() {
        return false;
    }

    /**
     * Appends every still-unbuilt {@link RuntimeFilter} produced inside this input to {@code out}.
     */
    default void collectUnbuiltProducedFilters(io.questdb.std.ObjList<RuntimeFilter> out) {
    }

    /**
     * Whether any still-unbuilt {@link RuntimeFilter} in {@code candidates} is consumed inside this input.
     */
    default boolean hasUnreadyRuntimeFilter(io.questdb.std.ObjList<RuntimeFilter> candidates) {
        return false;
    }

    /**
     * Runtime scan direction reported once opened when not known at plan time, or {@link RecordCursorFactory#SCAN_DIRECTION_OTHER}.
     */
    default int getScanDirection() {
        return RecordCursorFactory.SCAN_DIRECTION_OTHER;
    }

    /**
     * The rows this input reports before any attached dynamic runtime filter reduces them, or -1.
     */
    default long preDynamicFilterReportedSize() {
        return reportedSize();
    }

    /**
     * Whether {@link #limitRows(long, long)} can seek and bound rows directly on this input when
     * {@link #getScan()} is null.
     */
    default boolean canLimitRows() {
        return false;
    }

    /**
     * Whether {@link #limitRows(long, long)} bounds output to at most {@code hi - lo} rows without trailing ties,
     * see {@link io.questdb.griffin.batch.scan.ScanAccess#isExactRowLimit()}.
     */
    default boolean isExactRowLimit() {
        return true;
    }

    /**
     * Seeks and bounds this input to global rank window {@code [lo, hi)} until the next {@link #beginOpen}.
     * Call before the first {@link #prepare}, only when {@link #canLimitRows()} is true.
     */
    default void limitRows(long lo, long hi) {
        throw new UnsupportedOperationException();
    }

    /**
     * Whether the drivers of any nested segment inside this input may open late, see {@link SegmentRows#canOpenLate()}.
     */
    default boolean canOpenDriversLate() {
        return true;
    }

    /**
     * Whether a driver may open its source once {@link #prepare} ended, too, so that only as many open as there is work for.
     */
    default boolean canOpenLate() {
        return false;
    }

    /**
     * Whether other drivers do the work of {@link #prepare} for the first phase, see
     * {@link SegmentPreparation#canOverlap()}.
     */
    default boolean canOverlap() {
        return false;
    }

    /**
     * Whether the consumer may {@link #prepare} {@code phase}, one after the first, and do other work while that waits.
     */
    default boolean canPrepareAhead(int phase) {
        return false;
    }

    /**
     * The rows of the input when its snapshot tells them without counting, see {@link BatchSource#calculateSize()}.
     */
    long calculateSize();

    /**
     * The memory the preparation of the input takes at most under query memory limit {@code limit}, or -1 when unknown.
     */
    default long estimateBytes(long limit) {
        return -1;
    }

    /**
     * The consumer has read every row of the input, and uses no batch of it any more: an input that keeps rows lets go of
     * them.
     */
    default void finishRead() {
    }

    /**
     * The drivers that work for the {@link #prepare preparation} of the input now, see
     * {@link SegmentPreparation#getBusyDriverCount()}.
     */
    default int getBusyDriverCount() {
        return 0;
    }

    default int getPhaseCount() {
        return 1;
    }

    /**
     * The latest designated timestamp that a row of the open input can have, {@link Long#MIN_VALUE} for an input
     * without rows, or {@link Long#MAX_VALUE} when unknown.
     */
    default long getMaxTimestamp() {
        return Long.MAX_VALUE;
    }

    /**
     * The earliest designated timestamp that a row of the open input can have, {@link Long#MAX_VALUE} for an input
     * without rows, or {@link Long#MIN_VALUE} when unknown.
     */
    default long getMinTimestamp() {
        return Long.MIN_VALUE;
    }

    /**
     * The scan of the input, or null for an input that reads no table.
     */
    default @Nullable MorselScan getScan() {
        return null;
    }

    /**
     * Whether a step inside the input works long for each row, see {@link SegmentRows#hasCostlyRows()}.
     */
    default boolean hasCostlyRows() {
        return false;
    }

    /**
     * Whether every step inside the input joins the rows to few others, see {@link SegmentRows#hasSmallSecondInputs()}.
     */
    default boolean hasSmallSecondInputs() {
        return true;
    }

    /**
     * Whether the drivers read morsels of a scan, which they claim without waiting for one another.
     */
    default boolean isScanned() {
        return getScan() != null;
    }

    /**
     * Whether nothing else of the execution waits for what {@link #prepare} computes, see
     * {@link SegmentPreparation#isSelfContained()}.
     */
    default boolean isSelfContained() {
        return false;
    }

    /**
     * Whether one driver alone reads {@code phase}, see {@link SegmentPreparation.Host#useOneDriver}.
     */
    default boolean isSolo(int phase) {
        return false;
    }

    /**
     * The morsels the open input has at most after {@link #sizeMorsels} ran with {@code morselRowLimit}, or
     * {@link Integer#MAX_VALUE} when unbounded.
     */
    default int morselCount(int morselRowLimit) {
        final long rows = workBound();
        if (rows < 0) {
            return Integer.MAX_VALUE;
        }
        return (int) Math.min(Numbers.ceilDiv(rows, Math.max(1, morselRowLimit)), Integer.MAX_VALUE);
    }

    /**
     * The most rows of a morsel of {@code phase}, where {@link #sizeMorsels} told more for another phase.
     */
    default int morselRowLimit(int phase) {
        return Integer.MAX_VALUE;
    }

    /**
     * Whether the consumer must {@link #prepare} {@code phase} before the drivers read it.
     */
    default boolean needsPreparation(int phase) {
        return false;
    }

    /**
     * The source of the segment's driver {@code driver}, which the driver owns.
     */
    DriverSource newDriverSource(int driver);

    /**
     * The phase that follows {@code phase} once it has no more morsels: the next one, or the same again for an input that
     * plans the morsels of a phase in several rounds.
     */
    default int nextPhase(int phase) {
        return phase + 1;
    }

    /**
     * The bytes the stages of the input declare they write for each row they read, -1 when one of them cannot tell.
     */
    default long ownedRowBytes() {
        return 0;
    }

    /**
     * Completes what the drivers read in {@code phase}, on the segment's consumer before they read it, and returns the
     * phase, or a later one when the phases before it have no row, see {@link SegmentRows#prepare}: an input that other
     * drivers produce runs them to their end. It may return with saved state after registering a task wait, and the next
     * call goes on.
     */
    default int prepare(int phase, SegmentPreparation.Host host) {
        return phase;
    }

    /**
     * Ends the execution's read of the input, after its drivers stopped, and returns {@code failure} with the failure
     * to release folded in.
     */
    public @Nullable Throwable release(@Nullable Throwable failure);

    /**
     * Lets go of what nested preparations inside the input hold, before driver pipelines release.
     */
    default @Nullable Throwable releasePreparations(@Nullable Throwable failure) {
        return failure;
    }

    long reportedSize();

    /**
     * Whether batches served by this input keep their underlying native pages pinned until released, see
     * {@link BatchSource#retainsNativePages()}.
     */
    default boolean retainsNativePages() {
        final MorselScan scan = getScan();
        return scan != null && scan.hasMappedPages();
    }

    /**
     * How a consumer keeps the rows of the input by locator, or null where no consumer can.
     */
    default @Nullable RowRetention rowRetention() {
        return null;
    }

    /**
     * The rows of the input at most when it tells them without reading any, see {@link BatchSource#rowBound()}, or -1.
     */
    default long rowBound() {
        return reportedSize();
    }

    /**
     * Seeds any nested {@link FirstObservation} coordinators from open scans on the owner thread before drivers start.
     */
    default void seedFirstObservations() {
    }

    /**
     * Tells how many drivers may read the input in the open execution, before the first of them opens.
     */
    default void setDriverCount(int driverCount) {
    }

    /**
     * Stops the work the input does for the drivers: a serial input stops producing.
     */
    void stop();

    /**
     * Sizes the morsels of the open input for {@code driverCount} drivers before a driver claims one, and returns the most
     * rows that a driver claims at once: a batch, but for an input that serves any range of its rows, such as a scan, which
     * takes up to {@code morselRows} and cuts small tables finer so every driver stays balanced. The answer of an input that
     * {@code hasFixedMorsels()} does not depend on {@code driverCount}.
     */
    default int sizeMorsels(int morselRows, int driverCount) {
        return BatchRuntime.BATCH_ROW_COUNT;
    }

    /**
     * As {@link #sizeMorsels(int, int)}, scaling the minimum morsel floor by {@code workFactor} for costly per-row stages.
     */
    default int sizeMorsels(int morselRows, int driverCount, int workFactor) {
        return sizeMorsels(morselRows, driverCount);
    }

    /**
     * Whether {@code phase} waits until every morsel of the phases before it completed, see
     * {@link SegmentRows#waitsForEarlierPhases}.
     */
    default boolean waitsForEarlierPhases(int phase) {
        return false;
    }

    /**
     * The rows of the open input at most, as {@link #rowBound()} tells them, or -1 also when they do not tell how many
     * drivers have work, as those wait for a device rather than compute.
     */
    default long workBound() {
        return rowBound();
    }
}
