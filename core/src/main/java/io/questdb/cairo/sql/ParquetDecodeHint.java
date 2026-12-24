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

package io.questdb.cairo.sql;

/**
 * Hint declared by a random-access factory describing how it walks the base
 * cursor's rowIds. The Parquet decode-buffer pool scales its byte budget by
 * the pattern's factor: monotonic walks visit each frame at most once, so a
 * smaller working set fits; scattered walks may revisit frames in any order
 * and warrant the full configured budget.
 */
public enum ParquetDecodeHint {
    /**
     * A single forward (or backward) walk: a quarter of the configured budget
     * and at most 4 buffers cover the live frame plus the records that may
     * still be bound to recently visited ones.
     */
    MONOTONIC(2, 4),
    /**
     * Revisiting walk (sort emit, hash probes): the full configured budget;
     * 256 buffers cap the entry count so tiny row groups cannot grow the LRU
     * without bound before the byte budget binds. An active row-id
     * declaration raises the cap to the declared frame count, since
     * row-filtered entries retain only the declared rows.
     */
    SCATTERED(0, 256),
    /**
     * Walk that passes over the same frames in the same order again and again
     * (a read ordered by keys across page frames): the budget and the buffer cap
     * of SCATTERED. A full cache recycles the most recently decoded unpinned
     * buffer, so the frames the walk reaches first stay decoded across passes
     * and each pass decodes only the frames past them, where evicting the least
     * recently used buffer would decode every frame on every pass.
     */
    CYCLIC(0, 256);

    final int maxCachedBuffers;
    private final int rightShift;

    ParquetDecodeHint(int rightShift, int maxCachedBuffers) {
        this.rightShift = rightShift;
        this.maxCachedBuffers = maxCachedBuffers;
    }

    public long applyTo(long configuredBytes) {
        return configuredBytes >>> rightShift;
    }

    public int getMaxCachedBuffers() {
        return maxCachedBuffers;
    }
}
