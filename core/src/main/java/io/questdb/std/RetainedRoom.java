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
 * Decides, by the {@link RetainedCapacity} policy, how much room a reusable collection keeps each time it clears,
 * from the room each use needed: a use that grew the collection needed the room it grew it to; one that did not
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
     * Ends a use that emptied the collection, which has room for {@code capacity} values at the end, and returns the
     * room the collection keeps.
     */
    public int endUse(int capacity) {
        return endUse(capacity, 0);
    }

    /**
     * Ends a use of the collection, which has room for {@code capacity} values and holds {@code size} of them at the
     * end, and returns the room the collection keeps.
     */
    public int endUse(int capacity, int size) {
        return retainedCapacity.endUse(capacity > startCapacity ? capacity : size);
    }

    /**
     * Starts the next use of the collection, which has room for {@code capacity} values once the previous use trimmed
     * it.
     */
    public void startUse(int capacity) {
        startCapacity = capacity;
    }
}
