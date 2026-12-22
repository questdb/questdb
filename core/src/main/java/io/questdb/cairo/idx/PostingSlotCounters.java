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

import org.jetbrains.annotations.TestOnly;

import java.util.concurrent.atomic.AtomicLong;

/**
 * Process-wide counts of the pending-slot layouts {@link PostingIndexWriter} gives a batch, so tests can
 * assert that the fuzz tests reach them. A counter bumps when a batch changes layout, never per row.
 */
public final class PostingSlotCounters {
    private static final AtomicLong compactSlotFlushCount = new AtomicLong();
    private static final AtomicLong floorCappedGrowthCount = new AtomicLong();
    private static final AtomicLong moveToDirectSlotsCount = new AtomicLong();

    private PostingSlotCounters() {
    }

    /**
     * Flushes of a batch that still held keys in compact slots.
     */
    @TestOnly
    public static long getCompactSlotFlushCount() {
        return compactSlotFlushCount.get();
    }

    /**
     * Growths of a batch's direct range that the direct key floor, not doubling, stopped.
     */
    @TestOnly
    public static long getFloorCappedGrowthCount() {
        return floorCappedGrowthCount.get();
    }

    /**
     * Batches that moved their keys from compact slots to direct slots.
     */
    @TestOnly
    public static long getMoveToDirectSlotsCount() {
        return moveToDirectSlotsCount.get();
    }

    static void onCompactSlotFlush() {
        compactSlotFlushCount.incrementAndGet();
    }

    static void onFloorCappedGrowth() {
        floorCappedGrowthCount.incrementAndGet();
    }

    static void onMoveToDirectSlots() {
        moveToDirectSlotsCount.incrementAndGet();
    }
}
