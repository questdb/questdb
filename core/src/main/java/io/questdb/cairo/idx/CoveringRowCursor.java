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

package io.questdb.cairo.idx;

import io.questdb.cairo.sql.RowCursor;

public interface CoveringRowCursor extends RowCursor, CoveringIndexCursor {

    /**
     * Locates the texts, or the bytes of BINARY values, of column {@code includeIdx} of rows from {@code first} on, at most
     * {@code count}, of the run that {@link #readRun} read last. The rows count in the order of the cursor.
     */
    void locateTexts(int includeIdx, int first, int count, CoveredValues target);

    /**
     * Locates the values of fixed-size column {@code includeIdx} of rows {@code [first, first + count)} of the run that
     * {@link #readRun} read last. The rows count in the order of the cursor.
     */
    void locateValues(int includeIdx, int first, int count, CoveredValues target);

    /**
     * Moves to row {@code row} of the run that {@link #readRun} read last, for a read of its values one at a time.
     */
    void positionInRun(int row);

    /**
     * Writes the next rows, at most {@code count}, as INTs at {@code address}, each plus {@code rowOffset}, and returns
     * their number, or 0 after the last one. They are a run: the index has their values side by side.
     */
    int readRun(long address, int count, int rowOffset);

    /**
     * Reads at most one row, returning its offset from {@code minValue} or -1 when exhausted,
     * and sets the single-row run state for covered column accessors without writing to a buffer.
     */
    int readSingle();

    /**
     * Repositions an already-configured detached single-row cursor to {@code key} in {@code [minValue, maxValue]}
     * and returns its first (newest) matching row offset from {@code minValue}, or -1 when none exists.
     */
    default int readSingleForKey(int key, long minValue, long maxValue) {
        throw new UnsupportedOperationException();
    }

    long seekToLast();
}
