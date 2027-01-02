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
import io.questdb.std.IntList;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import io.questdb.std.QuietCloseable;
import org.jetbrains.annotations.Nullable;

/**
 * What a driver segment does besides running its drivers over its input, which its builder states before it builds
 * the segment: what the start of an execution waits for, see {@link SegmentScheduler}; the objects of the execution its
 * stages share that it owns; how the segment calculates its size; which operators of its drivers they borrow; and the
 * rows that stages of its drivers hold back, see {@link LateRows}. The rows own their spec and what the spec holds, see
 * {@link SegmentRows}.
 */
public final class SegmentSpec implements QuietCloseable {
    // the gates that all rows of the segment pass, or those of the input and of the join steps up to one of them
    private final ObjList<Gate> gates = new ObjList<>(0);
    // the objects of the execution that the stages of the segment, and of the segments that read it, share
    private final ObjList<QuietCloseable> owned = new ObjList<>(0);
    private final SegmentScheduler scheduler = new SegmentScheduler();
    // in the order of the stages that put them out
    private final ObjList<LateRows> lateRows = new ObjList<>(0);
    // the stage that each of the late rows enters
    private final IntList lateStages = new IntList(0);
    // the streamed windows shared across the drivers of the segment
    private final ObjList<DriverCountListener> windows = new ObjList<>(0);
    // the operators of each driver from this index on, which a live view owns and the drivers borrow, or -1
    private int borrowedFrom = -1;
    private @Nullable SizeCalculator sizeCalculator;

    /**
     * Frees the objects the segment owns, which its drivers and the segments that read it no longer read: they close
     * first.
     */
    @Override
    public void close() {
        final Throwable failure = Misc.freeObjListBestEffort(null, owned);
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
     * The rows that pass join step {@code step}, or those of the input for -1, pass {@code gate} next, which the segment
     * owns.
     */
    SegmentSpec addGate(Gate gate, int step) {
        gates.add(gate);
        scheduler.add(gate, step);
        return own(gate);
    }

    /**
     * The drivers read {@code rows}, which enter their stage {@code entryStage}, after every row of the segment's input and
     * the late rows of the stages before the one that puts them out. {@code step}: the join step that puts them out whether
     * or not a row reaches it, see {@link SegmentScheduler#addOuterStep}, or -1 for rows that a stage has only from others.
     */
    public SegmentSpec addLateRows(LateRows rows, int entryStage, int step) {
        int index = lateRows.size();
        while (index > 0 && lateStages.getQuick(index - 1) > entryStage) {
            index--;
        }
        lateRows.insert(index, 1, rows);
        lateStages.insert(index, entryStage);
        scheduler.addOuterStep(index, step, rows);
        return this;
    }

    /**
     * The segment calculates its size with {@code calculator} rather than from its scan's rows.
     */
    public SegmentSpec calculateSize(SizeCalculator calculator) {
        sizeCalculator = calculator;
        return this;
    }

    /**
     * Registers {@code window}, a streamed window that the drivers of the segment run together, which the segment owns.
     */
    public SegmentSpec addWindow(DriverCountListener window) {
        windows.add(window);
        return own(window);
    }

    /**
     * The segment owns {@code object}, an object of the execution that the stages of its drivers, and of the segments
     * that read the segment, share, which its builder built before them: the segment frees it once they are closed.
     */
    public SegmentSpec own(QuietCloseable object) {
        owned.add(object);
        return this;
    }

    int getBorrowedFrom() {
        return borrowedFrom;
    }

    ObjList<Gate> getGates() {
        return gates;
    }

    ObjList<LateRows> getLateRows() {
        return lateRows;
    }

    ObjList<DriverCountListener> getWindows() {
        return windows;
    }

    /**
     * What decides when the segments run that the drivers wait for.
     */
    public SegmentScheduler getScheduler() {
        return scheduler;
    }

    @Nullable SizeCalculator getSizeCalculator() {
        return sizeCalculator;
    }

    /**
     * Whether an open segment does not know of a gate whether the rows pass it, as its predicate waits.
     */
    boolean hasWaitingGate() {
        for (int i = 0, n = gates.size(); i < n; i++) {
            if (gates.getQuick(i).waitsForWal()) {
                return true;
            }
        }
        return false;
    }

    public interface DriverCountListener extends QuietCloseable {
        void setDriverCount(int driverCount);
    }

    public interface SizeCalculator {
        public long calculateSize(boolean directCount);
    }
}
