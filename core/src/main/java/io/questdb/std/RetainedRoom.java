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

package io.questdb.std;

/**
 * Trims a reusable collection, each time it clears, to the room its recent uses needed, by the
 * {@link RetainedCapacity} policy: a use that grew the collection needed the room it grew it to; one that did not
 * needed no more than the room the collection had when the use began, and at least the values it holds at the end,
 * none when the use emptied it.
 */
public final class RetainedRoom {
    private final RetainedCapacity retainedCapacity;
    private int startCapacity;

    /**
     * Tracks a collection that has room for {@code capacity} values and keeps at least that much.
     */
    public RetainedRoom(int capacity) {
        this(capacity, capacity);
    }

    /**
     * Tracks a collection that has room for {@code capacity} values and keeps at least {@code floor}.
     */
    public RetainedRoom(int floor, int capacity) {
        this.retainedCapacity = new RetainedCapacity(floor);
        this.startCapacity = capacity;
    }

    /**
     * Ends a use that emptied {@code collection}, trims the collection to the room it keeps, and starts its next use.
     */
    public void clearAndTrim(Trimmable collection) {
        clearAndTrim(collection, 0);
    }

    /**
     * Ends a use of {@code collection}, which holds {@code size} values at the end, empties the collection and trims it
     * to the room it keeps, and starts its next use.
     */
    public void clearAndTrim(Trimmable collection, int size) {
        final int capacity = collection.capacity();
        collection.clearAndTrim(retainedCapacity.endUse(capacity > startCapacity ? capacity : size));
        startCapacity = collection.capacity();
    }
}
