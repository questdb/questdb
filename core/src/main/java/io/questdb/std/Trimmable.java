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
 * A reusable collection that gives back the room one large use grew it to, so that a collection kept across uses does
 * not keep that memory. {@link RetainedRoom} trims one to the room its recent uses needed.
 */
public interface Trimmable extends Mutable {
    /**
     * The most values a collection keeps across {@link #clearAndTrim(int)} when its user caps it at a fixed room
     * rather than at the room its recent uses needed, see {@link RetainedRoom}.
     */
    int MAX_RETAINED_CAPACITY = 512;

    /**
     * Returns how many values the collection holds before it grows.
     */
    int capacity();

    /**
     * Empties the collection, and gives it back its initial capacity when it has room for more than
     * {@code maxRetainedCapacity} values.
     */
    default void clearAndTrim(int maxRetainedCapacity) {
        if (capacity() > maxRetainedCapacity) {
            restoreInitialCapacity();
        } else {
            clear();
        }
    }

    /**
     * Empties the collection and gives it back the capacity it was created with.
     */
    void restoreInitialCapacity();

    /**
     * Returns the most values the collection held at once since the previous call, or since it was created, and starts
     * counting again. Each operation that removes values first records how many the collection held, so the count
     * holds however the user of the collection emptied it in between, see {@link RetainedRoom}.
     */
    int takePeakSize();
}
