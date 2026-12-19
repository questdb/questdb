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

import io.questdb.cairo.CairoException;
import io.questdb.griffin.SqlException;
import io.questdb.griffin.SqlExecutionContext;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import org.jetbrains.annotations.Nullable;

/**
 * What a driver segment does besides running its drivers over its input, which its builder states before it builds
 * the segment: the preparations the start of an execution waits for, in order; the objects of the execution its
 * stages share that it owns; how the segment calculates its size; whether a branch of a UNION reads ahead of its
 * turn; whether a consumer that helps the drivers of a local delivery returns after each step; and which operators of
 * its drivers they borrow.
 * The segment binds itself to its spec as it is built, so a preparation made before the segment calls it through the
 * spec it was given. A source of the same execution that reads the segment adds its preparation before the segment
 * first opens, see {@link #prepare}. The segment owns its spec and what the spec holds.
 */
final class SegmentSpec implements QuietCloseable {
    // the objects of the execution that the stages of the segment, and of the segments that read it, share
    private final ObjList<QuietCloseable> owned = new ObjList<>();
    private final ObjList<Preparation> preparations = new ObjList<>();
    // the operators of each driver from this index on, which a live view owns and the drivers borrow, or -1
    private int borrowedFrom = -1;
    private boolean isSetScanAhead;
    private boolean isYieldingEachStep;
    private @Nullable SizeCalculator sizeCalculator;
    private @Nullable Start start;

    /**
     * Frees the preparations, then the objects the segment owns, which its drivers and the segments that read it no
     * longer read: they close first.
     */
    @Override
    public void close() {
        final Throwable failure = Misc.freeObjListBestEffort(Misc.freeObjListBestEffort(null, preparations), owned);
        preparations.clear();
        owned.clear();
        CairoException.rethrowCleanupFailure(failure);
    }

    /**
     * The drivers borrow their operators from index {@code index} on, which the live view that built the segment owns:
     * the drivers release them and never close them.
     */
    SegmentSpec borrowFrom(int index) {
        borrowedFrom = index;
        return this;
    }

    /**
     * The segment calculates its size with {@code calculator} rather than from its scan's rows.
     */
    SegmentSpec calculateSize(SizeCalculator calculator) {
        sizeCalculator = calculator;
        return this;
    }

    /**
     * The segment owns {@code object}, an object of the execution that the stages of its drivers, and of the segments
     * that read the segment, share, which its builder built before them: the segment frees it once they are closed.
     */
    SegmentSpec own(QuietCloseable object) {
        owned.add(object);
        return this;
    }

    /**
     * Adds {@code preparation} to those the start of an execution runs, in the order they were added: by the one that
     * builds the segment, or by a source of the same execution that reads it, before the segment first opens.
     */
    SegmentSpec prepare(Preparation preparation) {
        preparations.add(preparation);
        return this;
    }

    /**
     * The segment is a branch of a UNION whose lanes aggregate the rows, which its scan reads ahead of the branch's
     * turn, see {@link DriverSegment#startScanAhead()}.
     */
    SegmentSpec readAheadInSet() {
        isSetScanAhead = true;
        return this;
    }

    /**
     * A consumer with a task wait that helps the drivers of the segment's local delivery returns with saved state after
     * each step it helps: the consumer has other work meanwhile, as the builds of a join have, which start the next
     * build, launch insertions or decide a failure while the drivers collect, see {@link BatchHashBuilds}.
     */
    SegmentSpec yieldEachStep() {
        isYieldingEachStep = true;
        return this;
    }

    /**
     * The drivers of the open execution, which a preparation that sets up their operators sets up.
     */
    int getActiveDriverCount() {
        return start().getActiveDriverCount();
    }

    /**
     * Claims the first morsel of the segment's scan and opens it on the consumer's thread, before the drivers start:
     * false when the scan has no morsel.
     */
    boolean openFirstMorsel() {
        return start().openFirstMorsel();
    }

    /**
     * Runs the execution on one driver, on the consumer alone, before the drivers start: a preparation found that the
     * work the drivers share reads its input again for each driver.
     */
    void useOwner() {
        start().useOwner();
    }

    void bind(Start start) {
        assert this.start == null;
        this.start = start;
    }

    int getBorrowedFrom() {
        return borrowedFrom;
    }

    ObjList<Preparation> getPreparations() {
        return preparations;
    }

    @Nullable SizeCalculator getSizeCalculator() {
        return sizeCalculator;
    }

    boolean isSetScanAhead() {
        return isSetScanAhead;
    }

    boolean isYieldingEachStep() {
        return isYieldingEachStep;
    }

    private Start start() {
        assert start != null;
        return start;
    }

    /**
     * Work the start of an execution of the segment waits for, which the segment's consumer runs before the drivers
     * start: false when the segment produces no row. It may return with saved state after registering a task wait, and
     * the next call goes on; once it returned true, the execution runs it no more.
     */
    @FunctionalInterface
    interface Preparation extends QuietCloseable {
        @Override
        default void close() {
        }

        /**
         * Starts the preparation of an execution, forgetting the previous one's, once the segment's input opened.
         */
        default void open(SqlExecutionContext context) throws SqlException {
        }

        boolean prepare();

        /**
         * Adds the evidence of the preparation of the open execution to {@code sink}.
         */
        default void readEvidence(ExchangeEvidence sink) {
        }

        /**
         * Lets go of what the preparation of the execution holds, which it may have let go of already.
         */
        default @Nullable Throwable release(@Nullable Throwable failure) {
            return failure;
        }
    }

    interface SizeCalculator {
        long calculateSize(boolean directCount);
    }

    /**
     * The segment as its preparations see it before its drivers start, see {@link #bind}.
     */
    interface Start {
        int getActiveDriverCount();

        boolean openFirstMorsel();

        void useOwner();
    }
}
