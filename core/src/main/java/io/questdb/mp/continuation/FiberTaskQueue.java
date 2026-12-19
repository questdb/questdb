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

import org.jetbrains.annotations.Nullable;

/**
 * Claimed tasks that wait for a fiber, first in first out. A claimed task stays owned until it runs, so it is in at
 * most one queue and its own link holds its place without allocating a node.
 */
final class FiberTaskQueue {
    private FiberTask head;
    private volatile int size;
    private FiberTask tail;

    synchronized void add(FiberTask task) {
        assert task.nextQueued == null && task != tail;
        if (tail == null) {
            head = task;
        } else {
            tail.nextQueued = task;
        }
        tail = task;
        size++;
    }

    boolean isEmpty() {
        return size == 0;
    }

    synchronized @Nullable FiberTask poll() {
        final FiberTask task = head;
        if (task != null) {
            head = task.nextQueued;
            task.nextQueued = null;
            if (head == null) {
                tail = null;
            }
            size--;
        }
        return task;
    }
}
