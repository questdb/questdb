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

package io.questdb.cairo.lv;

import io.questdb.std.Numbers;

/**
 * Where a seed sweep resumes, and what it has to check on the base snapshot it resumes on
 * before it feeds a row. The resume setup in {@code LiveViewRefreshJob.runSeedSweep} writes it
 * once it has read the view's table and the checkpoint timeline; the checks settle it on the
 * pinned snapshot.
 * <p>
 * A sweep that resumes on a snapshot pinned after the one its rows came from - after a restart,
 * or after a base metadata change freed the pin - cannot trust a row offset counted on the
 * older one: the base may have dropped, TTL-evicted, truncated or back-filled rows below it. So
 * the resume names its position by content instead, as the timestamp of the newest row the
 * restored checkpoint root covers and the number of the root's rows at that timestamp, and it
 * checks that the new snapshot still holds what the sweep re-reads and that no commit since
 * the older snapshot changed rows at or below the view's newest row.
 * <p>
 * Used by the refresh worker only, under the refresh latch.
 */
public final class LiveViewSeedResumePlan {
    // The sweep's base cursor position is owed: the base rows below the key timestamp, plus the
    // rows at it through the key's last one, counted on the pinned snapshot.
    public static final int CHECK_POSITION = 1;
    // The pinned snapshot must still hold the rows the sweep re-reads: those the view's table
    // holds past the restored root, which the sweep feeds again without writing them.
    public static final int CHECK_RANGE = 2;
    // No base commit between the snapshot the view's rows came from and the pinned one may have
    // added, replaced or upserted a row at or below the view's newest row.
    public static final int CHECK_WALK = 4;
    private int checksOwed;
    // The view's table's newest timestamp, Numbers.LONG_NULL when the table is empty.
    private long frontierTs = Numbers.LONG_NULL;
    // The view's rows at frontierTs.
    private long frontierTsRows;
    // A read of the resume failed on a fault a retry may get past, and the flush-retry budget
    // runs out on it: the resume then reads it as the safe answer instead (see isDegraded).
    private boolean hasDegradableFault;
    // The flush-retry budget ran out on a degradable fault, and the resume takes the safe
    // answer to the reads that keep failing: no root, no walk floor from the view's newest
    // block, and a base commit that cannot be read counted as a change.
    private boolean isDegraded;
    // The restored root's newest timestamp, Numbers.LONG_NULL when the sweep resumes without one.
    private long keyTs = Numbers.LONG_NULL;
    // The root's rows at keyTs.
    private long keyTsRows;
    // The lowest timestamp of the rows the sweep re-reads, and how many of the view's rows sit
    // in [rangeLoTs, frontierTs).
    private long rangeLoTs = Numbers.LONG_NULL;
    private long rangeRows;
    // The base cursor offset the restored root was sealed at, counted on the snapshot of its
    // own sweep; Numbers.LONG_NULL without a root.
    private long rootCursorOffset = Numbers.LONG_NULL;
    // The newest base seqTxn every row of the view's table agrees with: the walk reads the
    // base commits above it.
    private long walkFloorSeqTxn;

    public void clear() {
        checksOwed = 0;
        frontierTs = Numbers.LONG_NULL;
        frontierTsRows = 0;
        hasDegradableFault = false;
        isDegraded = false;
        keyTs = Numbers.LONG_NULL;
        keyTsRows = 0;
        rangeLoTs = Numbers.LONG_NULL;
        rangeRows = 0;
        rootCursorOffset = Numbers.LONG_NULL;
        walkFloorSeqTxn = 0;
    }

    public void clearDegradableFault() {
        hasDegradableFault = false;
    }

    public int getChecksOwed() {
        return checksOwed;
    }

    public long getFrontierTs() {
        return frontierTs;
    }

    public long getFrontierTsRows() {
        return frontierTsRows;
    }

    public long getKeyTs() {
        return keyTs;
    }

    public long getKeyTsRows() {
        return keyTsRows;
    }

    public long getRangeLoTs() {
        return rangeLoTs;
    }

    public long getRangeRows() {
        return rangeRows;
    }

    public long getRootCursorOffset() {
        return rootCursorOffset;
    }

    public long getWalkFloorSeqTxn() {
        return walkFloorSeqTxn;
    }

    public boolean hasDegradableFault() {
        return hasDegradableFault;
    }

    public boolean isDegraded() {
        return isDegraded;
    }

    public boolean isOwed(int check) {
        return (checksOwed & check) != 0;
    }

    public void markDegradableFault() {
        hasDegradableFault = true;
    }

    /**
     * Records the plan the resume setup derived. Leaves the degraded mode as it is: the setup
     * runs again after the fault that set it.
     */
    public void of(
            int checksOwed,
            long keyTs,
            long keyTsRows,
            long rootCursorOffset,
            long frontierTs,
            long frontierTsRows,
            long rangeLoTs,
            long rangeRows,
            long walkFloorSeqTxn
    ) {
        this.checksOwed = checksOwed;
        this.keyTs = keyTs;
        this.keyTsRows = keyTsRows;
        this.rootCursorOffset = rootCursorOffset;
        this.frontierTs = frontierTs;
        this.frontierTsRows = frontierTsRows;
        this.rangeLoTs = rangeLoTs;
        this.rangeRows = rangeRows;
        this.walkFloorSeqTxn = walkFloorSeqTxn;
    }

    public void setDegraded(boolean isDegraded) {
        this.isDegraded = isDegraded;
    }

    public void settle(int check) {
        checksOwed &= ~check;
    }
}
