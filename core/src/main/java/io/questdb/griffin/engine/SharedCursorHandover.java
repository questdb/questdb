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
 * The hand-over of a factory's own cursor, the primary, that a shared cursor of the same factory opened first, as a
 * shared cursor on the build side of a hash join does: the factory's getCursor() then takes the open primary over
 * instead of opening it again. It records the shared cursor that opened the primary, its owner, so that only the owner
 * closes a primary nobody took over; another shared cursor that closes first leaves the primary open for the owner.
 */
public final class SharedCursorHandover implements Mutable {
    private Object owner;

    /**
     * Forgets the owner, as closing the primary does.
     */
    @Override
    public void clear() {
        owner = null;
    }

    /**
     * Records that the shared cursor {@code owner} opened the primary.
     */
    public void open(Object owner) {
        assert this.owner == null;
        this.owner = owner;
    }

    /**
     * Whether the shared cursor {@code reader}, which closes, opened the primary that nobody took over; it then closes
     * the primary.
     */
    public boolean release(Object reader) {
        if (owner != reader) {
            return false;
        }
        owner = null;
        return true;
    }

    /**
     * Takes over the primary a shared cursor opened, for getCursor(); returns whether one did.
     */
    public boolean takeOver() {
        if (owner == null) {
            return false;
        }
        owner = null;
        return true;
    }
}
