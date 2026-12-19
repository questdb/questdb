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

import io.questdb.std.DirectLongList;

/**
 * Publishes the columns of retained rows by their locators, for one publishing thread at a time; the
 * {@link RetainedRows} that made it owns it.
 */
interface RowFetch {
    /**
     * Publishes the located columns of the rows of the {@code count} locators of {@code locators} from {@code lo} on,
     * in their order, into {@code output}: published column {@code c} of the retained rows, see
     * {@link RetainedRows#isLocated}, into output column {@code column + c}. It may map the output's index list
     * {@code mappingSlot} onto storage the rows keep, and leaves every other column and index list of the output as
     * they are. A locator may repeat.
     * <p>
     * A fetch that waits for reads under a task-wait sink registers its wait with the sink and throws
     * {@link io.questdb.griffin.QueryPendingException}: the caller changes no state of its own before the fetch
     * returns, and calls it again with the same arguments, the same list included, once the wait fires, which continues
     * the fetch; it calls no other fetch of the rows meanwhile. A fetch without a sink waits in place.
     */
    void fetch(DirectLongList locators, int lo, int count, BatchView output, int column, int mappingSlot);

    /**
     * The bytes of memory the fetch holds besides the output as its last fetch returned: the windows that read the
     * located values of its rows back, which it keeps for the fetches after it. A consumer that sizes its batches by the
     * bytes of their rows counts them, so that a batch and its read-back take no more than the batch's share of the
     * query's memory. 0 for a fetch that reads nothing back.
     */
    default long getHeldBytes() {
        return 0;
    }
}
