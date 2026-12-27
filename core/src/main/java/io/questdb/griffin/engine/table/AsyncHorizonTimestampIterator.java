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

import io.questdb.std.DirectLongList;
import io.questdb.std.QuietCloseable;
import io.questdb.std.Unsafe;

/**
 * Iterator that produces horizon timestamps (master_timestamp + offset) in sorted order
 * using K-way merge.
 * <p>
 * Each offset defines a sorted stream of horizon timestamps over the master rows.
 * A min-heap of size K (number of offsets) merges these streams into globally
 * sorted order without materializing or sorting all tuples.
 * <p>
 * For each master row in a page frame and each offset in the offset list, this generates
 * tuples of (horizonTimestamp, masterRowIndex, offsetIndex). The tuples are produced in
 * horizonTimestamp order, enabling efficient sequential ASOF lookups.
 * <p>
 * Returns horizon timestamps in master's resolution (master_ts + offset).
 * Callers must scale externally for ASOF lookup when master/slave timestamp types differ.
 */
public class AsyncHorizonTimestampIterator implements QuietCloseable {
    private final int[] heapOffsetIdx;
    private final long[] heapPos;
    private final long[] heapTs;
    private final long[] offsets;
    private long currentHorizonTs;
    private long currentIndex;
    // Position within the filtered rows list, i.e., the compact buffer index
    // used by PageFrameFilteredMemoryRecord for late-materialized columns.
    private long currentMasterRowCompactIdx;
    // Absolute row index within the page frame (e.g., filteredRows[pos]).
    private long currentMasterRowIdx;
    private int currentOffsetIdx;
    private DirectLongList filteredRows;
    private long frameRowLo;
    private int heapSize;
    private boolean isFiltered;
    // Exclusive upper bound of the stream positions: a filtered-list position, or a row
    // position relative to frameRowLo for an unfiltered frame.
    private long positionHi;
    private long tsColumnAddress;
    private long tupleCount;

    public AsyncHorizonTimestampIterator(long[] offsets) {
        this(offsets, 0);
    }

    AsyncHorizonTimestampIterator(long[] offsets, int paddingBytes) {
        this.offsets = offsets;
        // The GC can move any of the three arrays next to another slot's hot state.
        // Only offsets.length entries participate in the merge.
        final int k = offsets.length;
        final int longCapacity = Math.addExact(k, paddingBytes / Long.BYTES);
        this.heapTs = new long[longCapacity];
        this.heapPos = new long[longCapacity];
        this.heapOffsetIdx = new int[Math.addExact(k, paddingBytes / Integer.BYTES)];
    }

    @Override
    public void close() {
    }

    /**
     * Returns the horizon timestamp of the current tuple.
     */
    public long getHorizonTimestamp() {
        return currentHorizonTs;
    }

    /**
     * Returns the compact index of the current master row within the filtered rows list.
     * This is the sequential position (0, 1, 2, ...) used to index into compact buffers
     * created by late materialization with {@code fillWithNulls=false}.
     */
    public long getMasterRowCompactIndex() {
        return currentMasterRowCompactIdx;
    }

    /**
     * Returns the master row index of the current tuple (relative to frame start).
     * For an unfiltered range, it is {@code frameRowLo} plus the position within the range.
     */
    public long getMasterRowIndex() {
        return currentMasterRowIdx;
    }

    /**
     * Returns the offset index of the current tuple.
     */
    public int getOffsetIndex() {
        return currentOffsetIdx;
    }

    /**
     * Advances to the next tuple and returns true, or returns false if there are no more tuples.
     * After a true return, use {@link #getHorizonTimestamp()}, {@link #getMasterRowIndex()},
     * and {@link #getOffsetIndex()} to access the current tuple's values.
     */
    public boolean next() {
        if (currentIndex >= tupleCount) {
            return false;
        }
        // Read min from heap root
        currentHorizonTs = heapTs[0];
        long pos = heapPos[0];
        int offsetIdx = heapOffsetIdx[0];
        currentOffsetIdx = offsetIdx;
        currentMasterRowCompactIdx = pos;
        currentMasterRowIdx = isFiltered ? filteredRows.get(pos) : frameRowLo + pos;

        // Advance this stream to the next position
        long nextPos = pos + 1;
        if (nextPos < positionHi) {
            long nextRowIdx = isFiltered ? filteredRows.get(nextPos) : (frameRowLo + nextPos);
            long nextHorizonTs = HorizonTimestampIterator.addTimestampAndOffset(readTimestamp(nextRowIdx), offsets[offsetIdx]);
            // Replace root and restore heap property
            heapTs[0] = nextHorizonTs;
            heapPos[0] = nextPos;
            siftDown();
        } else {
            // Stream exhausted: remove root by replacing with last element
            heapSize--;
            if (heapSize > 0) {
                heapTs[0] = heapTs[heapSize];
                heapPos[0] = heapPos[heapSize];
                heapOffsetIdx[0] = heapOffsetIdx[heapSize];
                siftDown();
            }
        }
        currentIndex++;
        return true;
    }

    /**
     * Initializes the iterator for a new page frame.
     *
     * @param tsColumnAddress base address of the timestamp column data
     * @param frameRowLo      first row index in the frame
     * @param frameRowCount   number of rows in the frame
     */
    public void of(long tsColumnAddress, long frameRowLo, long frameRowCount) {
        this.tsColumnAddress = tsColumnAddress;
        this.frameRowLo = frameRowLo;
        this.positionHi = frameRowCount;
        this.isFiltered = false;
        this.filteredRows = null;
        this.tupleCount = Math.multiplyExact(frameRowCount, offsets.length);
        this.currentIndex = 0;
        initHeap(frameRowCount > 0 ? frameRowLo : -1, 0, frameRowCount > 0);
    }

    /**
     * Initializes the iterator for filtered rows in a page frame.
     *
     * @param tsColumnAddress base address of the timestamp column data
     * @param filteredRows    list of filtered row indices
     */
    public void ofFiltered(long tsColumnAddress, DirectLongList filteredRows) {
        ofFiltered(tsColumnAddress, filteredRows, 0, filteredRows.size());
    }

    /**
     * Initializes the iterator for the filtered rows at positions {@code [lo, hi)} of the list.
     * {@link #getMasterRowCompactIndex()} then reports the position within the whole list.
     *
     * @param tsColumnAddress base address of the timestamp column data
     * @param filteredRows    list of filtered row indices
     * @param lo              first list position, inclusive
     * @param hi              last list position, exclusive
     */
    public void ofFiltered(long tsColumnAddress, DirectLongList filteredRows, long lo, long hi) {
        this.tsColumnAddress = tsColumnAddress;
        this.positionHi = hi;
        this.filteredRows = filteredRows;
        this.isFiltered = true;
        this.tupleCount = Math.multiplyExact(hi - lo, offsets.length);
        this.currentIndex = 0;
        initHeap(hi > lo ? filteredRows.get(lo) : -1, lo, hi > lo);
    }

    private void heapInsert(long ts, long pos, int offsetIdx) {
        int i = heapSize++;
        heapTs[i] = ts;
        heapPos[i] = pos;
        heapOffsetIdx[i] = offsetIdx;
        siftUp(i);
    }

    private void initHeap(long firstRowIdx, long firstPos, boolean hasRows) {
        heapSize = 0;
        if (hasRows) {
            long firstMasterTs = readTimestamp(firstRowIdx);
            for (int k = 0, n = offsets.length; k < n; k++) {
                long horizonTs = HorizonTimestampIterator.addTimestampAndOffset(firstMasterTs, offsets[k]);
                heapInsert(horizonTs, firstPos, k);
            }
        }
    }

    private long readTimestamp(long rowIdx) {
        return Unsafe.getLong(tsColumnAddress + (rowIdx << 3));
    }

    private void siftDown() {
        // "Hole" sift-down: save root, move smaller children up, place saved element at final position.
        // This halves array writes compared to swapping at each level.
        long savedTs = heapTs[0];
        long savedPos = heapPos[0];
        int savedOffsetIdx = heapOffsetIdx[0];
        int i = 0;
        while (true) {
            int left = 2 * i + 1;
            if (left >= heapSize) {
                break;
            }
            int smallest = left;
            int right = left + 1;
            if (right < heapSize && heapTs[right] < heapTs[left]) {
                smallest = right;
            }
            if (savedTs <= heapTs[smallest]) {
                break;
            }
            heapTs[i] = heapTs[smallest];
            heapPos[i] = heapPos[smallest];
            heapOffsetIdx[i] = heapOffsetIdx[smallest];
            i = smallest;
        }
        heapTs[i] = savedTs;
        heapPos[i] = savedPos;
        heapOffsetIdx[i] = savedOffsetIdx;
    }

    private void siftUp(int i) {
        while (i > 0) {
            int parent = (i - 1) / 2;
            if (heapTs[i] >= heapTs[parent]) {
                break;
            }
            swap(i, parent);
            i = parent;
        }
    }

    private void swap(int a, int b) {
        long t;
        t = heapTs[a];
        heapTs[a] = heapTs[b];
        heapTs[b] = t;
        t = heapPos[a];
        heapPos[a] = heapPos[b];
        heapPos[b] = t;
        int ti = heapOffsetIdx[a];
        heapOffsetIdx[a] = heapOffsetIdx[b];
        heapOffsetIdx[b] = ti;
    }
}
