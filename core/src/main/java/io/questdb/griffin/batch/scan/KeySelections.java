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

import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.std.Misc;
import org.jetbrains.annotations.Nullable;

/**
 * The selections of a {@link MorselSource} that choose the rows of a morsel by their keys, and what these share: the
 * reads of an index, with the values it covers or the latest row of each key, and the rows that a key filter keeps. A
 * source builds them once it opens for a read with a candidate predicate or covered values, or once such a read claims a
 * morsel, so a source that reads whole ranges of its frames has none.
 */
final class KeySelections {
    final CoveredSelection covered;
    final IndexKeySelection indexKeys;
    final KeyFilterSelection keyFilter;
    // the rows of the claimed morsel that an index read selects
    final KeyRows keyRows;
    final LatestSelection latest;
    final ListedRowsSelection listed;
    final PostingCursor posting = new PostingCursor();
    final StreamedRowsSelection streamed;

    /**
     * Owns {@code predicate}, the candidate predicate of a latest read, or null.
     */
    KeySelections(MorselSource source, @Nullable BatchLatestPredicate predicate) {
        this.keyRows = new KeyRows(posting);
        this.keyFilter = new KeyFilterSelection(source, this);
        this.indexKeys = new IndexKeySelection(source, this);
        this.latest = new LatestSelection(source, this, predicate);
        this.covered = new CoveredSelection(source, this);
        this.listed = new ListedRowsSelection(source, this);
        this.streamed = new StreamedRowsSelection(source, this);
    }

    @Nullable Throwable close(@Nullable Throwable failure) {
        failure = latest.closePredicate(failure);
        covered.close();
        return failure;
    }

    @Nullable Throwable leaveMorsel(@Nullable Throwable failure) {
        return latest.leaveMorsel(failure);
    }

    /**
     * Prepares the selections for the execution of {@code executionContext}, which takes memory with the first rows that
     * need it.
     */
    void open(SqlExecutionContext executionContext) {
        keyRows.open(executionContext.getMemoryTracker());
        listed.setMemoryTracker(executionContext.getMemoryTracker());
        latest.open(executionContext);
    }

    void openPredicate(SqlExecutionContext executionContext) throws SqlException {
        latest.openPredicate(executionContext);
    }

    /**
     * Lets go of what the selections hold for the execution, except for the candidates of a latest read, see
     * {@link LatestSelection#releaseCandidates}.
     */
    @Nullable Throwable release(@Nullable Throwable failure) {
        failure = latest.release(failure);
        failure = latest.releasePredicate(failure);
        failure = covered.release(failure);
        failure = indexKeys.release(failure);
        keyRows.close();
        failure = Misc.freeBestEffort(failure, posting);
        return listed.release(failure);
    }
}
