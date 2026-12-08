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

package io.questdb.cairo;

import io.questdb.std.str.Path;

import java.io.Closeable;

public interface IDGenerator extends Closeable {
    void close();

    void ensureAtLeast(long minId);

    long getCurrentId();

    long getNextId();

    default void open() {
        open(null);
    }

    void open(Path path);

    /**
     * Makes sure that {@link #getNextId()} never returns an id at or below {@code id} again, after a reopen too.
     * Ids are allocated elsewhere and recorded here: a replica registers tables with the ids their primary gave
     * them, and its own ids must not collide with them once it is promoted. Never lowers the counter.
     */
    default void raiseTo(long id) {
        ensureAtLeast(id);
    }

    void reset();

    void resync();
}
