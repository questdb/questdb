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

import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

import java.util.function.Function;
import java.util.function.Predicate;

/**
 * Cache for externally created objects, e.g. {@link io.questdb.cairo.sql.RecordCursorFactory}.
 * <p>
 * Note: implementations are not necessarily thread-safe.
 */
public interface AssociativeCache<V> extends QuietCloseable, Mutable {

    int capacity();

    void invalidate(@NotNull CharSequence key, Predicate<V> matches);

    V poll(@NotNull CharSequence key);

    /**
     * A non-null lease keeps the cached value resident. Returning null transfers ownership of the value.
     */
    V poll(@NotNull CharSequence key, Function<V, V> acquire);

    /**
     * Polls {@code key} only if a cached value is present and satisfies {@code filter}, without incrementing
     * miss metrics or removing non-matching entries.
     */
    default V pollIf(@NotNull CharSequence key, @Nullable Function<V, V> acquire, @NotNull Predicate<V> filter) {
        return null;
    }

    void put(@NotNull CharSequence key, @Nullable V value);

    void putShared(@NotNull CharSequence key, @NotNull V value);
}
