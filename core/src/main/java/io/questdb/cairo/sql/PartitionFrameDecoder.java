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
 */
public interface PartitionFrameDecoder extends DecodeResourceReleaser, QuietCloseable {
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
            long rowLo,
            long rowHi,
            long survivorRowsAddress,
            long survivorRowCount,
            boolean fillNulls
    );

    /**
     * Decode a full subframe, install its output views into {@code buffers}, and
     * return the owning, non-zero decode-resource handle.
     */
    long decodeSubframe(RowGroupBuffers buffers, long rowLo, long rowHi);

    /**
     * Decode leading rows starting at {@code rowLo} up to {@code rowHi}, stopping once
     * {@code maxRows} surviving rows have been produced or {@code rowHi} is reached.
     * Install the output views into {@code buffers} and return the owning, non-zero
     * decode-resource handle.
     */
    default long decodeSubframe(RowGroupBuffers buffers, long rowLo, long rowHi, int maxRows) {
        return decodeSubframe(buffers, rowLo, rowHi);
    }

    /**
     * Decode trailing rows ending at {@code rowHi} down to {@code rowLo}, stopping once
     * {@code maxRows} surviving rows have been produced or {@code rowLo} is reached.
     * Output rows are installed in ascending order into {@code buffers}. When
     * {@code retainRuns} is true, the decoder retains the resolved row plan for a
     * follow-up {@link #materializeRetainedWithBase} call.
     */
    default long decodeTrailingSubframe(RowGroupBuffers buffers, long rowLo, long rowHi, int maxRows, boolean retainRuns) {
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
            long rowLo,
            long rowHi,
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
            long rowLo,
            long rowHi,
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
}
