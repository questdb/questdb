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

package io.questdb.mp.continuation;

/**
 * Single-use authorization for one Fiber mount segment. The runtime calls {@link #onMount} before
 * changing the Fiber to MOUNTED and always follows it with one {@link #onUnmount} call on the
 * same carrier. A grant returned before the runtime obtains a fiber receives only onUnmount(false).
 * A failed mount also receives onUnmount(false).
 * The session then completes accounting and, if appropriate, requests the next dispatch through
 * {@link FiberDispatchSession#completeDispatch}.
 */
public interface FiberDispatchTicket {
    /**
     * Whether this ticket also needs cooperative accounting while the Fiber cannot yield.
     */
    default boolean needsBlockingPoll() {
        return false;
    }

    /**
     * Invoked from an explicitly cooperative execution boundary while this ticket owns the
     * currently mounted Fiber segment. Implementations must keep the ordinary path allocation-free.
     */
    default void onCooperativePoll() {
    }

    void onMount(FiberDispatchRequest request);

    /**
     * Accounts the interval ending at a live FIBER/non-FIBER transition. Must not yield or throw:
     * the caller may already have changed lock ownership. Report failures at the next poll.
     */
    default void onSuspensionModeChange(boolean isFiberMode) {
    }

    void onUnmount(FiberDispatchRequest request, boolean wasMounted);
}
