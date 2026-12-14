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
 * Trims a reusable collection, each time a use of it ends, to the room its recent uses needed, by the
 * {@link RetainedCapacity} policy: a use needed the most values the collection held at once during it, see
 * {@link Trimmable#takePeakSize()}, and a collection that grows by doubling has room for up to twice as many.
 */
public final class RetainedRoom {
    private final RetainedCapacity retainedCapacity;

    /**
     * Tracks a collection that keeps room for at least {@code floor} values, usually the room it was created with.
     */
    public RetainedRoom(int floor) {
        this.retainedCapacity = new RetainedCapacity(floor);
    }

    /**
     * Ends a use of {@code collection}: empties it, and gives it back its initial capacity when it has more room than
     * its recent uses needed.
     */
    public void clearAndTrim(Trimmable collection) {
        collection.clear();
        if (collection.capacity() > retainedCapacity.endUseMaxCapacity(collection.takePeakSize())) {
            collection.restoreInitialCapacity();
        }
    }
}
