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

package io.questdb.griffin.engine.groupby;

import io.questdb.cairo.sql.RecordCursor;

/**
 * Tracks who holds the owner state of a factory that serves shared cursors, see
 * {@link io.questdb.cairo.sql.RecordCursorFactory#getSharedCursor}: the base cursor that the primary cursor
 * aggregates and the functions bound to it. The first of {@code getCursor()} and {@code getSharedCursor()} in an
 * execution opens the owner state.
 * <p>
 * The owner state stays open while either the primary cursor holds it ({@code isPrimaryHeld}) or at least one shared
 * cursor holds it ({@code holderCount > 0}). Both primary and shared cursors can close in any order — including an
 * early primary close (such as {@code Except*}/{@code Intersect*} closing {@code cursorB} after hashing) while sibling
 * shared cursors still read the shared maps, or a shared-only execution where the primary never opens. The last owner
 * to release closes {@code owner}.
 * <p>
 * The owner thread of the query opens and closes the cursors, so this class does not synchronize.
 */
public final class SharedCursorOwnership {
    private final RecordCursor owner;
    private int holderCount;
    private boolean isPrimaryHeld;

    /**
     * @param owner         the primary cursor, whose close() releases the owner state
     * @param isPrimaryHeld true when the primary cursor already opened the owner state before this object was created
     */
    public SharedCursorOwnership(RecordCursor owner, boolean isPrimaryHeld) {
        this.owner = owner;
        this.isPrimaryHeld = isPrimaryHeld;
    }

    /**
     * Called by {@code getCursor()}: returns true when active shared holders already keep the owner state open,
     * which the primary cursor then adopts (the caller should rewind with {@code toTop()}). Returns false when no
     * shared cursor holds the owner state and the caller must open it and then call {@link #markPrimaryOpen()}.
     */
    public boolean claimPrimary() {
        if (holderCount > 0) {
            isPrimaryHeld = true;
            return true;
        }
        return false;
    }

    /**
     * Forgets all holders when the factory closes, so that closing the owner frees it unconditionally and a shared
     * cursor that closes later does not release the owner state the factory already freed.
     */
    public void clear() {
        holderCount = 0;
        isPrimaryHeld = false;
    }

    /**
     * Called by {@code getCursor()} once it opened the owner state.
     */
    public void markPrimaryOpen() {
        isPrimaryHeld = true;
    }

    /**
     * Returns the holder for a shared cursor, which holds the owner state while the shared cursor is open.
     */
    public Holder newHolder() {
        return new Holder();
    }

    /**
     * Called at the top of the primary cursor's {@code close()}. Releases primary ownership and returns {@code true}
     * iff no shared holder remains, meaning {@code close()} must proceed to free the owner state. When {@code false},
     * active shared cursors keep the owner state alive until the last {@link Holder#release()} closes {@code owner}.
     */
    public boolean releasePrimary() {
        isPrimaryHeld = false;
        return holderCount == 0;
    }

    public final class Holder {
        private boolean isHolding;

        /**
         * Called when the shared cursor opened: it holds the owner state until it closes. Idempotent.
         */
        public void hold() {
            if (!isHolding) {
                isHolding = true;
                holderCount++;
            }
        }

        /**
         * Called when the shared cursor closes. The last holder to close releases the owner state when the primary
         * cursor no longer holds it. Idempotent: the parents of a cursor can close it more than once on error paths.
         */
        public void release() {
            if (isHolding) {
                isHolding = false;
                if (holderCount > 0 && --holderCount == 0 && !isPrimaryHeld) {
                    owner.close();
                }
            }
        }
    }
}
