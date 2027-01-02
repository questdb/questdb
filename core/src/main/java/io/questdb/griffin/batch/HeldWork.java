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

package io.questdb.griffin.batch;

import io.questdb.std.FiberLocal;
import io.questdb.std.Misc;
import io.questdb.std.ObjList;
import org.jetbrains.annotations.Nullable;

/**
 * Tracks resources currently held by a {@link SharedRows} producer: nested {@link SharedRows}
 * producer roles, armed {@link SideWork} waits, and registered saved-state waits
 * ({@link ProgressWait}, {@code WaitWalFunction}, {@code ExplicitReadWait}).
 * <p>
 * Ownership follows the thread of control via a {@link FiberLocal} scope entered only in
 * {@link SharedRows#complete} via package-private {@link #enter(HeldWork)}. Entering a
 * {@code HeldWork} records nested resources acquired inside it with zero steady-state
 * allocation and zero overhead on non-shared queries or {@link BatchDriver} hot paths. Calling
 * {@link #letGo(Throwable)} releases all held resources in reverse acquisition (LIFO) order so
 * handing back a shared producer never strands another reader waiting forever or leaves a
 * stopped outer segment's cancellation signal bound on a surviving reader's saved wait.
 */
public final class HeldWork {
    private static final FiberLocal<Scope> SCOPE = new FiberLocal<>(Scope::new);
    private final ObjList<Held> items = new ObjList<>(0);

    /**
     * Records {@code item} in the active {@link SharedRows} scope, if any, and returns whether an active scope
     * captured it so the caller can skip {@link #unhold(Held)} when no scope was active.
     */
    public static boolean hold(Held item) {
        final HeldWork active = SCOPE.get().current;
        if (active != null) {
            active.add(item);
            return true;
        }
        return false;
    }

    /**
     * Removes {@code item} from the active {@link SharedRows} scope, if any.
     */
    public static void unhold(Held item) {
        final HeldWork active = SCOPE.get().current;
        if (active != null) {
            active.remove(item);
        }
    }

    /**
     * Returns the active {@link HeldWork} scope on the current fiber or thread, or null.
     */
    static @Nullable HeldWork current() {
        return SCOPE.get().current;
    }

    /**
     * Makes {@code next} the active scope on the current fiber or thread and returns the previous one.
     */
    static @Nullable HeldWork enter(@Nullable HeldWork next) {
        final Scope scope = SCOPE.get();
        final HeldWork previous = scope.current;
        scope.current = next;
        return previous;
    }

    /**
     * Adds {@code item} if not already present (by reference identity), preserving acquisition order for LIFO release.
     */
    void add(Held item) {
        for (int i = items.size() - 1; i >= 0; i--) {
            if (items.getQuick(i) == item) {
                return;
            }
        }
        items.add(item);
    }

    /**
     * Forgets all tracked entries without releasing them (used on open reset).
     */
    void clear() {
        items.clear();
    }

    /**
     * Whether any resource is currently held in this scope.
     */
    boolean hasHeld() {
        return items.size() > 0;
    }

    /**
     * Releases all held resources in reverse acquisition (LIFO) order, folding any cleanup failures
     * into {@code failure}. Runs with no active scope so cleanup never registers new items.
     */
    @Nullable Throwable letGo(@Nullable Throwable failure) {
        if (items.size() == 0) {
            return failure;
        }
        final HeldWork previous = enter(null);
        try {
            while (items.size() > 0) {
                final Held item = items.popLast();
                try {
                    failure = item.letGo(failure);
                } catch (Throwable th) {
                    failure = Misc.foldCleanupFailure(failure, th);
                }
            }
        } finally {
            enter(previous);
        }
        return failure;
    }

    /**
     * Removes {@code item} from this scope if present.
     */
    void remove(Held item) {
        for (int i = items.size() - 1; i >= 0; i--) {
            if (items.getQuick(i) == item) {
                items.remove(i);
                return;
            }
        }
    }

    /**
     * A resource whose ownership can be relinquished when its holding {@link SharedRows} producer hands back work.
     */
    @FunctionalInterface
    public interface Held {
        /**
         * Releases this held resource, folding any cleanup failure into {@code failure}.
         * Implementations must be idempotent if the resource already completed or was released.
         */
        @Nullable Throwable letGo(@Nullable Throwable failure);
    }

    private static final class Scope {
        private @Nullable HeldWork current;
    }
}
