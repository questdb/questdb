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

import io.questdb.std.DirectLongList;
import io.questdb.std.MemoryTag;
import io.questdb.std.MemoryTracker;
import io.questdb.std.QuietCloseable;
import org.jetbrains.annotations.Nullable;

/**
 * What a RIGHT or FULL hash join knows of the hashed rows of each key when it evaluates its match filter once per row
 * of one input, see {@link io.questdb.griffin.plan.logical.MatchFilterScope}: a LONG of the key's map value holds
 * {@link #UNFILTERED}, {@link #EMPTY}, {@link #ALL_PASS} or, for a key whose rows the filter splits, the offset in
 * {@link #rowIds} of the count of its passing rows, which follow in the order of the key's chain. The join tests the
 * hashed rows of a key on the first probe of the key and records the passing rows as it walks the chain: a key whose
 * rows all pass or all fail takes no memory, and the list starts only at the first row that differs from the rows
 * before it, so a walk the consumer stops early leaves no partial state once {@link #abort} drops it.
 */
final class HashJoinBucketStates implements QuietCloseable {
    /**
     * Every hashed row of the key passes the filter, or, for a filter over the probed input, a probed row passed it
     * with the key, so the join matched every row of the key.
     */
    static final long ALL_PASS = -3;
    /**
     * No hashed row of the key passes the filter.
     */
    static final long EMPTY = -2;
    /**
     * The join has not tested the rows of the key: no probed row found the key, or, for a filter over the probed
     * input, no probed row that found it passed the filter.
     */
    static final long UNFILTERED = -1;
    private final DirectLongList rowIds = new DirectLongList(16, MemoryTag.NATIVE_LONG_LIST, true);
    // The offset in rowIds of the count of the passing rows of the key the join tests, -1 until a row fails after
    // rows passed or passes after rows failed.
    private long compactionStart = -1;
    private long failed;
    private long passed;
    // The window of rowIds the join reads: the passing rows of a key that it returns for a probed row, or that it
    // skips as it returns the unmatched rows of the key.
    private long windowEnd;
    private long windowPos;

    /**
     * Drops the rows recorded for a key whose test the join did not finish, which leaves the key untested.
     */
    void abort() {
        if (compactionStart > -1) {
            rowIds.setPos(compactionStart);
        }
        compactionStart = -1;
        failed = 0;
        passed = 0;
        windowPos = 0;
        windowEnd = 0;
    }

    /**
     * Forgets every key, as the join builds its hash table again.
     */
    void clear() {
        abort();
        rowIds.clear();
    }

    @Override
    public void close() {
        compactionStart = -1;
        abort();
        rowIds.close();
    }

    /**
     * Starts the list of the passing rows of the key at its first failing row, which the rows before it all passed:
     * the caller adds their ids with {@link #addPassedRow}, in the order of the key's chain, then calls {@link #fail}.
     */
    void beginPassedRows() {
        assert compactionStart < 0 && failed == 0 && passed > 0;
        openList();
    }

    void addPassedRow(long rowId) {
        rowIds.add(rowId);
    }

    /**
     * Records that the current row of the key fails the filter, after {@link #beginPassedRows} when
     * {@link #passedBeforeFirstFail} counts rows.
     */
    void fail() {
        assert failed > 0 || passed == 0 || compactionStart > -1;
        failed++;
    }

    boolean hasWindowRow() {
        return windowPos < windowEnd;
    }

    long nextWindowRow() {
        assert windowPos < windowEnd;
        return rowIds.get(windowPos++);
    }

    void of(@Nullable MemoryTracker tracker) {
        rowIds.setMemoryTracker(tracker);
    }

    /**
     * Opens the window of the passing rows of a key the filter split, see {@link #seal}.
     */
    void openWindow(long state) {
        assert state > -1;
        windowPos = state + 1;
        windowEnd = windowPos + rowIds.get(state);
    }

    /**
     * The rows of the key that passed the filter before the current row, the first to fail it, whose ids the list
     * needs; 0 once a row failed, as the list then holds the rows that passed.
     */
    long passedBeforeFirstFail() {
        return failed == 0 ? passed : 0;
    }

    /**
     * Records that row {@code rowId} of the key passes the filter.
     */
    void pass(long rowId) {
        if (failed > 0) {
            if (compactionStart < 0) {
                openList();
            }
            rowIds.add(rowId);
        }
        passed++;
    }

    /**
     * Ends the test of the key's rows and returns the key's state.
     */
    long seal() {
        final long state;
        if (failed == 0) {
            assert passed > 0;
            state = ALL_PASS;
        } else if (passed == 0) {
            state = EMPTY;
        } else {
            assert compactionStart > -1 && rowIds.size() - compactionStart - 1 == passed;
            rowIds.set(compactionStart, passed);
            state = compactionStart;
        }
        compactionStart = -1;
        failed = 0;
        passed = 0;
        return state;
    }

    /**
     * Whether the next row of the window is row {@code rowId}, which the window then moves past.
     */
    boolean skipsWindowRow(long rowId) {
        if (windowPos < windowEnd && rowIds.get(windowPos) == rowId) {
            windowPos++;
            return true;
        }
        return false;
    }

    private void openList() {
        rowIds.reopen();
        compactionStart = rowIds.size();
        rowIds.add(0);
    }
}
