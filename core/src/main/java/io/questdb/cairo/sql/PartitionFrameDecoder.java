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

import io.questdb.griffin.engine.table.parquet.RowGroupBuffers;
import io.questdb.std.DirectIntList;
import io.questdb.std.DirectLongList;
import io.questdb.std.QuietCloseable;

/**
 * Task-local materializer for an immutable, Rust-owned partition-frame state.
 * The state itself belongs to {@link io.questdb.cairo.TableReader}. A caller
 * prepares one borrowed base-view set for a window, materializes any number of
 * logical subframes, then releases the window before the backing views.
 * <p>
 * Subframe decode handles returned by this interface may outlive both
 * {@link #releaseWindow()} and {@link #close()} when retained by downstream
 * batches; see {@link DecodeResourceReleaser#releaseDecodeResource(long)} for
 * the required cross-thread and post-close release contract.
 */
public interface PartitionFrameDecoder extends DecodeResourceReleaser, QuietCloseable {
    int DEFAULT_COALESCE_SELECTIVITY_PERMILLE = 600;
    int DISABLE_COALESCE_SELECTIVITY_PERMILLE = 1001;
    int EXTENT_DESCRIPTOR_LONGS = 4;
    long EXTENT_FLAG_DIRECT_IO = 1L;
    int EXTERNAL_BUFFER_LONGS = 4;
    int REMAINING_BASE_LAYOUT_COMPACT_SURVIVORS = 1;
    int REMAINING_BASE_LAYOUT_WINDOW_INDEXED = 0;

    /**
     * Supplies keys from a requested preceding base window; views are consumed synchronously.
     */
    default void addBaseWindow(int windowIndex, long baseViewsAddress, int baseViewCount) {
        throw new UnsupportedOperationException();
    }

    void bind(long state);

    /**
     * Decode a filtered subframe, install its output views into {@code buffers}
     * at {@code columnOffset}, and return the owning, non-zero decode-resource
     * handle. Zero survivors are valid.
     */
    long decodeFilteredSubframe(
            RowGroupBuffers buffers,
            int columnOffset,
            int rowLo,
            int rowHi,
            long survivorRowsAddress,
            long survivorRowCount,
            boolean fillNulls
    );

    /**
     * Decode a full subframe, install its output views into {@code buffers}, and
     * return the owning, non-zero decode-resource handle.
     */
    long decodeSubframe(RowGroupBuffers buffers, int rowLo, int rowHi);

    /**
     * Decode leading rows starting at {@code rowLo} up to {@code rowHi}, stopping once
     * {@code maxRows} surviving rows have been produced or {@code rowHi} is reached.
     * Install the output views into {@code buffers} and return the owning, non-zero
     * decode-resource handle.
     */
    default long decodeSubframe(RowGroupBuffers buffers, int rowLo, int rowHi, int maxRows) {
        return decodeSubframe(buffers, rowLo, rowHi);
    }

    /**
     * Decode trailing rows ending at {@code rowHi} down to {@code rowLo}, stopping once
     * {@code maxRows} surviving rows have been produced or {@code rowLo} is reached.
     * Output rows are installed in ascending order into {@code buffers}. When
     * {@code retainRuns} is true, the decoder retains the resolved row plan for a
     * follow-up {@link #materializeRetainedWithBase} call.
     */
    default long decodeTrailingSubframe(RowGroupBuffers buffers, int rowLo, int rowHi, int maxRows, boolean retainRuns) {
        return decodeSubframe(buffers, rowLo, rowHi);
    }

    /**
     * Returns the inclusive-exclusive base row range {@code [baseLo, baseHi)} referenced
     * by the decode owning {@code resource}, packed via
     * {@link io.questdb.std.Numbers#encodeLowHighInts(int, int)}, or {@code -1} when not
     * reported. Returns {@code 0} ({@code baseLo == 0, baseHi == 0}) when no base rows
     * survived.
     */
    default long decodedBaseRowRange(long resource) {
        return -1;
    }

    /**
     * Returns the exact number of logical input rows from {@code rowLo} (leading) or
     * from {@code rowHi} (trailing) consumed by the decode owning {@code resource}, or
     * {@code -1} when the decoder decoded the whole requested {@code [rowLo, rowHi)} range.
     */
    default long decodedInputRowCount(long resource) {
        return -1;
    }

    /**
     * Replays the retained surviving rows from a prior keys-only trailing decode using
     * {@code projectionPairs} and newly supplied {@code baseViewsAddress} (e.g. a sliced
     * Parquet base range), installing the output views into {@code buffers}.
     */
    default long materializeRetainedWithBase(
            RowGroupBuffers buffers,
            int rowLo,
            int rowHi,
            DirectIntList projectionPairs,
            long baseViewsAddress,
            int baseViewCount
    ) {
        throw new UnsupportedOperationException();
    }

    /**
     * Returns the exact number of output rows the decode owning {@code resource} produced,
     * including zero, or {@code -1} when the decoder does not report it. A frame whose
     * declared row count is not exact ({@link PageFrame#isExactRowCount()}) may only be
     * decoded by a decoder that reports this count.
     */
    default long decodedRowCount(long resource) {
        return -1;
    }

    /**
     * Whether {@code windowIndex} has its base and Run rows in the key order of one dedup
     * version given the base's {@code baseDedupSortVersion}, so a backward cut does not need
     * to align to a timestamp boundary.
     */
    default boolean isKeyOrderedWindow(int windowIndex, long baseDedupSortVersion) {
        return false;
    }

    /**
     * Materialize the requested remaining columns in the supplied order for a previously
     * discovered subframe. Install the views into {@code buffers} at {@code columnOffset}
     * and return the owning, non-zero decode-resource handle. Columns must belong to the
     * prepared remaining projection.
     */
    long materializeRemaining(
            RowGroupBuffers buffers,
            int columnOffset,
            DirectIntList columns,
            int rowLo,
            int rowHi,
            long survivorRowsAddress,
            long survivorRowCount,
            boolean fillNulls
    );

    /**
     * Prepare exactly one native window cursor from the fixed descriptors. Has
     * replace semantics: closes any existing cursor and opens a new one. The
     * projection pairs are one contiguous {@code [columnId, columnType]}
     * array whose first {@code primaryColumnCount} entries are the primary
     * projection and the rest the remaining projection. Each column ID is the
     * original writer index, preserved across type changes.
     *
     * @param baseDedupSortVersion the dedup version whose keys order the base rows of the window within
     *                             each designated timestamp, see
     *                             {@link io.questdb.cairo.ParquetMetaFileReader#getRowGroupDedupSortVersion},
     *                             or {@link io.questdb.cairo.ParquetMetaFileReader#DEDUP_SORT_VERSION_UNSET}
     *                             when no such order is known. The caller vouches for the order: a decoder
     *                             that resolves duplicates may rely on it.
     */
    void prepareWindow(
            int windowIndex,
            DirectIntList projectionPairs,
            int primaryColumnCount,
            long baseViewsAddress,
            int baseViewCount,
            long baseDedupSortVersion,
            long memoryTrackerAddress
    );

    /**
     * Prepare a native window cursor over a cut base row range {@code [baseRowLo, baseRowHi)}.
     * {@code baseRowLo == 0} and {@code baseRowHi < 0} opens the full window;
     * {@code baseRowLo == 0} and {@code baseRowHi > 0} opens a forward cut {@code [0, baseRowHi)};
     * {@code baseRowLo > 0} and {@code baseRowHi < 0} opens a backward cut {@code [baseRowLo, baseRows)}.
     */
    default void prepareWindow(
            int windowIndex,
            DirectIntList projectionPairs,
            int primaryColumnCount,
            long baseViewsAddress,
            int baseViewCount,
            long baseDedupSortVersion,
            long memoryTrackerAddress,
            int baseRowLo,
            int baseRowHi
    ) {
        if (baseRowLo != 0 || baseRowHi >= 0) {
            throw new UnsupportedOperationException();
        }
        prepareWindow(
                windowIndex,
                projectionPairs,
                primaryColumnCount,
                baseViewsAddress,
                baseViewCount,
                baseDedupSortVersion,
                memoryTrackerAddress
        );
    }

    /**
     * Earlier base window needed to resolve a shared timestamp, or -1 when ready.
     */
    default int requiredBaseWindow() {
        return -1;
    }

    @Override
    void releaseDecodeResource(long resource);

    /**
     * Returns the exact source-row sidecar owned by {@code resource}, or {@code 0} when absent.
     */
    default long sourceRowRefsAddress(long resource) {
        return 0;
    }

    /**
     * Returns the logical timestamp column parallel to {@link #sourceRowRefsAddress(long)}.
     */
    default long sourceRowTimestampsAddress(long resource) {
        return 0;
    }

    void releaseWindow();

    /**
     * Whether this decoder supports opening a window on a cut base row range via
     * {@link #prepareWindow(int, DirectIntList, int, long, int, long, long, int, int)}.
     */
    default boolean supportsBaseCut() {
        return false;
    }

    /**
     * Whether this decoder supports external extent planning and zero-copy installation
     * via {@link #planWindowExtentsAdaptive(int)}, {@link #installExtents(long, DirectLongList)},
     * {@link #planFetchRunRowsExtents(DirectLongList, DirectIntList)}, and
     * {@link #fetchRunRowsWithExtents}.
     */
    default boolean supportsExplicitExtents() {
        return false;
    }

    /**
     * Whether this decoder supports lazy Phase 2 remaining base views supplied via
     * {@link #planRemainingExtents} and {@link #materializeRemainingWithBase}.
     */
    default boolean supportsLazyRemainingBase() {
        return false;
    }

    /**
     * Synchronous O(K) late materialization of Run rows identified by {@code SourceRowRef}
     * locators ({@code ref < 0}).
     */
    default long fetchRunRows(
            RowGroupBuffers buffers,
            int columnOffset,
            DirectLongList refs,
            DirectIntList projectionPairs,
            long memoryTrackerAddress
    ) {
        throw new UnsupportedOperationException();
    }

    /**
     * Async-ready O(K) late materialization of Run rows using caller-supplied external extent buffers
     * matching {@code plan} (4 longs per buffer: {@code [addr, validLen, releaseFnAddr, releaseCtxAddr]}).
     */
    default long fetchRunRowsWithExtents(
            RowGroupBuffers buffers,
            int columnOffset,
            long plan,
            DirectLongList externalBuffers,
            DirectLongList refs,
            DirectIntList projectionPairs,
            long memoryTrackerAddress
    ) {
        throw new UnsupportedOperationException();
    }

    /**
     * Returns the number of surviving base-row indices captured in a Phase 2 remaining-extent plan.
     */
    default int getExtentPlanBaseSurvivorCount(long plan) {
        throw new UnsupportedOperationException();
    }

    /**
     * Returns the number of coalesced physical file extents in {@code plan}.
     */
    default int getExtentPlanCount(long plan) {
        throw new UnsupportedOperationException();
    }

    /**
     * Returns the total byte length of the packed UTF-8 path buffer required by
     * {@link #writeExtentPlanPaths(long, long, int)}.
     */
    default int getExtentPlanPathsSize(long plan) {
        throw new UnsupportedOperationException();
    }

    /**
     * Installs caller-supplied external extent buffers matching {@code plan} into the currently
     * prepared window cursor with zero copies.
     */
    default void installExtents(long plan, DirectLongList externalBuffers) {
        throw new UnsupportedOperationException();
    }

    /**
     * Returns whether {@code plan} already covers all remaining payload columns (a coalesced plan).
     */
    default boolean isExtentPlanIncludingRemaining(long plan) {
        throw new UnsupportedOperationException();
    }

    /**
     * Materializes Phase 2 remaining columns for {@code survivorRowsAddress[0..survivorRowCount)}
     * while binding lazily-acquired base payload views solely for this call.
     */
    default long materializeRemainingWithBase(
            RowGroupBuffers buffers,
            int columnOffset,
            DirectIntList columns,
            int rowLo,
            int rowHi,
            long survivorRowsAddress,
            long survivorRowCount,
            boolean fillNulls,
            long remainingBaseViewsAddress,
            int remainingBaseViewCount,
            int remainingBaseLayout
    ) {
        if (remainingBaseViewCount == 0) {
            return materializeRemaining(
                    buffers,
                    columnOffset,
                    columns,
                    rowLo,
                    rowHi,
                    survivorRowsAddress,
                    survivorRowCount,
                    fillNulls
            );
        }
        throw new UnsupportedOperationException();
    }

    /**
     * Returns the cumulative filter selectivity observed on the prepared window cursor
     * in per-mille ({@code 0..1000}), or {@code -1} before any filtered observation.
     */
    default int observedSelectivityPermille() {
        return -1;
    }

    /**
     * Plans the minimal coalesced file extents required to execute {@link #fetchRunRowsWithExtents}
     * for {@code refs} and {@code projectionPairs}.
     */
    default long planFetchRunRowsExtents(DirectLongList refs, DirectIntList projectionPairs) {
        throw new UnsupportedOperationException();
    }

    /**
     * Plans Phase 2 remaining-column extents for ONLY the Runs, Parts, and base rows hit by
     * {@code survivorRowsAddress[0..survivorRowCount)} in {@code [rowLo, rowHi)}.
     */
    default long planRemainingExtents(
            DirectIntList columns,
            int rowLo,
            int rowHi,
            long survivorRowsAddress,
            long survivorRowCount
    ) {
        throw new UnsupportedOperationException();
    }

    /**
     * Plans coalesced file extents for the prepared window's Phase 1 columns (or all prepared
     * columns when {@code includeRemaining} is {@code true}).
     */
    default long planWindowExtents(boolean includeRemaining) {
        throw new UnsupportedOperationException();
    }

    /**
     * Adaptive counterpart to {@link #planWindowExtents(boolean)} using {@code selectivityHintPermille}
     * ({@code -1} to use this cursor's observed selectivity, or {@code 0..1000}).
     */
    default long planWindowExtentsAdaptive(int selectivityHintPermille) {
        throw new UnsupportedOperationException();
    }

    /**
     * Adaptive window extent planning using this cursor's observed selectivity.
     */
    default long planWindowExtentsAdaptive() {
        return planWindowExtentsAdaptive(-1);
    }

    /**
     * Releases a native extent plan handle returned by {@link #planWindowExtents},
     * {@link #planWindowExtentsAdaptive}, {@link #planRemainingExtents}, or
     * {@link #planFetchRunRowsExtents}. Safe to call with {@code 0}.
     */
    default void releaseExtentPlan(long plan) {
        if (plan != 0) {
            throw new UnsupportedOperationException();
        }
    }

    /**
     * Opts in to zero-copy borrowing of pure-base outputs directly from caller-supplied base views.
     */
    default void setAllowBorrowedBase(boolean allow) {
    }

    /**
     * Configures the adaptive selectivity coalescing threshold in per-mille ({@code 0..1001}).
     */
    default void setCoalesceSelectivityPermille(int permille) {
    }

    /**
     * Copies the surviving base-row indices of {@code plan} into {@code out}.
     */
    default void writeExtentPlanBaseSurvivors(long plan, DirectIntList out) {
        throw new UnsupportedOperationException();
    }

    /**
     * Writes {@code extentCount * EXTENT_DESCRIPTOR_LONGS} packed longs
     * {@code [pathOffLen, fileOffset, readLen, flags]} into {@code out}.
     */
    default void writeExtentPlanDescriptors(long plan, DirectLongList out) {
        throw new UnsupportedOperationException();
    }

    /**
     * Copies packed UTF-8 file paths for {@code plan} into native memory at {@code outAddr}.
     */
    default int writeExtentPlanPaths(long plan, long outAddr, int cap) {
        throw new UnsupportedOperationException();
    }
}
