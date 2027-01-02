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

package io.questdb.griffin.batch.scan;

import io.questdb.griffin.batch.BatchView;
import io.questdb.std.DirectIntList;
import io.questdb.std.DirectLongList;

/**
 * A reader that may read a window of its rows in two phases for the filter of the first predicate over its scan, see
 * {@link MorselReader#openLateFilter}: the batches of the first phase hold the filter's columns, and once the filter
 * has chosen the rows it keeps of the window, the reader reads the other columns of those rows alone, which the filter
 * then emits through it. The {@link LateFilterRows} of the filter keep the rows.
 */
interface LateFilterSource {

    /**
     * The filter no longer reads the source.
     */
    void closeLateFilter();

    /**
     * Emits into {@code output} the next batch of the rows the filter kept of the window, from the one at
     * {@code offset} of {@code rows}, in scan order, and returns how many it emitted.
     */
    int emitFilterRows(BatchView output, DirectLongList rows, int offset);

    /**
     * Whether the batch the filter evaluates is the last of the window.
     */
    boolean isLastFilterInput();

    /**
     * Whether the source reads the rows that the filter keeps of the batch it evaluates, see {@link #sampleFilterRows}.
     */
    boolean isSamplingFilterRows();

    /**
     * Reads the columns other than the filter's of {@code rows}, the rows of the window the filter keeps, ascending.
     */
    void readFilterPayload(DirectLongList rows);

    /**
     * The filter kept the rows {@code selection} names of {@code input}, the batch it evaluated, whether it collects
     * them or not; with {@code isFailed}, the evaluation of a row failed, after the rows the filter kept before it.
     */
    void sampleFilterRows(BatchView input, DirectIntList selection, boolean isFailed);

    /**
     * Samples all rows of {@code input} without materializing a {@code 0..rowCount-1} selection list.
     * Returns {@code true} when sampling was handled or unnecessary; returns {@code false} to fall back
     * to {@link #sampleFilterRows(BatchView, DirectIntList, boolean)}.
     */
    default boolean trySampleAllFilterRows(BatchView input) {
        return !isSamplingFilterRows();
    }
}
