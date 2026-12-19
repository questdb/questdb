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

package io.questdb.legacy.cairo.sql;

import org.jetbrains.annotations.Nullable;

/**
 * Scan factory capable of opening a {@link TailWindowCursor} when armed by an
 * enclosing {@code LimitRecordCursorFactory} for a negative {@code LIMIT}.
 * <p>
 * The enclosing limit arms this source immediately before calling
 * {@code base.getCursor(executionContext)} and disarms it in a {@code finally}
 * block. If a gate above this source (such as a false runtime-constant gate)
 * returns an empty cursor without opening this source,
 * {@link #consumeOpenedTailWindowCursor()} returns {@code null}.
 */
public interface TailWindowSource {

    /**
     * Arms this source so its next {@code getCursor()} opens a
     * {@link TailWindowCursor} sized for {@code need} tail rows.
     *
     * @param need positive number of tail rows required ({@code -lo})
     */
    void armTailWindow(long need);

    /**
     * Returns and clears the {@link TailWindowCursor} opened while this source
     * was armed, or {@code null} if {@code getCursor()} did not run (for
     * example, when a false gate above short-circuited cursor creation).
     *
     * @return the opened tail-window cursor, or {@code null}
     */
    @Nullable
    TailWindowCursor consumeOpenedTailWindowCursor();

    /**
     * Disarms this source after {@code base.getCursor()} finishes or throws so
     * subsequent non-tail-window opens run normally.
     */
    void disarmTailWindow();

    /**
     * Returns {@code true} if this source can serve a reverse page-frame scan
     * for tail-windowing without conflicting with an existing pushed-down limit
     * or fan-out limit.
     *
     * @return {@code true} if tail-windowing is supported
     */
    boolean supportsTailWindow();
}
