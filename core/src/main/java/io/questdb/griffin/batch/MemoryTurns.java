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

import io.questdb.cairo.sql.async.AsyncQueryProgressState;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.TestOnly;

/**
 * The turns that the drivers of a segment take at the memory of a query with a limit, where a step of one of their stages
 * needs a lot of it for as long as it runs: one driver may have enough for what all of them at once have not. The steps run
 * side by side until one of them runs out of memory, and one after another from then on. So a step fails only if it does
 * alone.
 * <p>
 * A driver may keep memory between two steps. Once it is short, a step frees what the others keep. Only a driver that needs
 * its memory for the rows of an earlier morsel goes on with it, and the others wait until it does not: it waits for none of
 * them, whereas one of a later morsel may, as the consumer reads the morsels in order.
 */
public final class MemoryTurns {
    private final ObjList<Holder> holders = new ObjList<>();
    private final AsyncQueryProgressState progress = new AsyncQueryProgressState();
    // whether a step ran out of memory in this execution
    private boolean isShort;
    private int openCount;
    private int stepCount;

    /**
     * Adds a stage of a driver, before the first execution.
     */
    public void add(Holder holder) {
        holders.add(holder);
    }

    /**
     * Begins a step of {@code holder}, and returns whether it has the memory alone until {@link #end}. A driver that has to
     * wait for others does so through {@code wait}, and calls again when it goes on.
     */
    public boolean begin(Holder holder, ProgressWait wait) {
        wait.resume();
        while (true) {
            wait.observe();
            synchronized (this) {
                if (!isShort || stepCount == 0 && freeOthers(holder)) {
                    stepCount++;
                    return isShort;
                }
            }
            wait.await();
        }
    }

    /**
     * Has {@code holder} free what it keeps, as it drops the rows that need it.
     */
    public void drop(Holder holder) {
        boolean shouldSignal = false;
        try {
            synchronized (this) {
                shouldSignal = isShort;
                holder.freeMemory(true);
            }
        } finally {
            if (shouldSignal) {
                progress.signalProgress();
            }
        }
    }

    /**
     * Ends a step of {@code holder}. {@code isShort}: it ran out of memory, and begins again.
     */
    public void end(Holder holder, boolean isShort) {
        boolean shouldSignal = isShort;
        try {
            synchronized (this) {
                stepCount--;
                if (isShort) {
                    this.isShort = true;
                    holder.freeMemory(true);
                }
                shouldSignal = this.isShort;
            }
        } finally {
            if (shouldSignal) {
                progress.signalProgress();
            }
        }
    }

    @TestOnly
    public long getProgressVersionForTesting() {
        return progress.getVersion();
    }

    /**
     * A wait for the turn of one driver.
     */
    public ProgressWait newWait() {
        return new ProgressWait(progress);
    }

    /**
     * Marks a holder open for an execution, resetting shared state only when the first holder opens.
     */
    public synchronized void open() {
        if (openCount++ == 0) {
            isShort = false;
            stepCount = 0;
        }
    }

    /**
     * Marks a holder released for an execution, resetting shared state once the last holder releases.
     */
    public synchronized void release() {
        assert openCount > 0;
        if (--openCount == 0) {
            isShort = false;
            stepCount = 0;
        }
    }

    /**
     * Frees what the other stages keep, and returns whether that was all that other drivers keep. The driver of
     * {@code holder} has one morsel in all of its stages, and what they need for its rows stays.
     */
    private boolean freeOthers(Holder holder) {
        final int morsel = holder.getMorsel();
        boolean isAll = true;
        for (int i = 0, n = holders.size(); i < n; i++) {
            final Holder other = holders.getQuick(i);
            if (other != holder) {
                final int otherMorsel = other.getMorsel();
                isAll &= other.freeMemory(otherMorsel > morsel) || otherMorsel == morsel;
            }
        }
        return isAll;
    }

    /**
     * A stage of a driver that takes turns. Others call it between its steps, under the lock of the turns.
     */
    public interface Holder {
        /**
         * Frees the memory that the driver keeps between two steps, and returns whether it did. What it needs for rows that
         * are not out stays unless {@code isForced}: the driver computes that again.
         */
        public boolean freeMemory(boolean isForced);

        /**
         * The ordinal of the driver's morsel, whose rows it computes, or {@link Integer#MAX_VALUE} before its first one.
         */
        public int getMorsel();
    }
}
