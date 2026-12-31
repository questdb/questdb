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

package io.questdb.griffin.engine;

import io.questdb.std.Mutable;

/**
 * Reference-counted lifecycle coordinator for a factory's primary cursor and any shared cursors reading
 * its materialized or aggregated state.
 * <p>
 * Whichever consumer (primary or shared) opens first opens the underlying cursor, and the underlying cursor
 * remains open until every open consumer (both the primary handle, if acquired, and all acquired shared
 * handles) has closed. This allows consumers to open and close in any order — for example, a shared cursor
 * on the build side of a hash join opening before {@code getCursor()}, or the primary cursor or one shared
 * cursor closing while another consumer is still reading.
 */
public final class SharedCursorHandover implements Mutable {
    private boolean primaryOpen;
    private int sharedCount;

    /**
     * Undoes a failed {@link #acquirePrimary()} when opening the underlying cursor threw.
     */
    public void abortPrimary() {
        primaryOpen = false;
    }

    /**
     * Acquires the primary cursor handle.
     *
     * @return {@code true} if the underlying cursor is already open (opened by a shared consumer),
     * {@code false} if the caller must open the underlying cursor
     */
    public boolean acquirePrimary() {
        assert !primaryOpen;
        final boolean alreadyOpen = sharedCount > 0;
        primaryOpen = true;
        return alreadyOpen;
    }

    /**
     * Acquires a shared cursor handle.
     *
     * @return {@code true} if the underlying cursor is already open,
     * {@code false} if the caller must open the underlying cursor
     */
    public boolean acquireShared() {
        final boolean alreadyOpen = isUnderlyingOpen();
        sharedCount++;
        return alreadyOpen;
    }

    /**
     * Resets all open state, for forced teardown during factory close.
     */
    @Override
    public void clear() {
        primaryOpen = false;
        sharedCount = 0;
    }

    /**
     * Returns whether any primary or shared consumer currently holds the underlying cursor open.
     */
    public boolean isUnderlyingOpen() {
        return primaryOpen || sharedCount > 0;
    }

    /**
     * Releases the primary cursor handle (idempotent).
     *
     * @return {@code true} if the primary handle was open and no shared consumers remain,
     * meaning the caller must close the underlying cursor
     */
    public boolean releasePrimary() {
        if (!primaryOpen) {
            return false;
        }
        primaryOpen = false;
        return sharedCount == 0;
    }

    /**
     * Releases a shared cursor handle.
     *
     * @return {@code true} if no primary or shared consumers remain,
     * meaning the caller must close the underlying cursor
     */
    public boolean releaseShared() {
        assert sharedCount > 0;
        sharedCount--;
        return !primaryOpen && sharedCount == 0;
    }
}
